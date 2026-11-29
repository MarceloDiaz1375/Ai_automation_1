from __future__ import annotations

import asyncio
from typing import Any

import httpx

from src.logger_config import setup_logger

TRANSIENT_STATUS_CODES = {429, 500, 502, 503, 504}
PERMANENT_STATUS_CODES = {400, 401, 403, 404, 422}


class DataCollector:
    """Cliente HTTP asíncrono resiliente para consultar endpoints de una API."""

    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = 5.0,
        max_retries: int = 3,
        backoff_base: float = 0.25,
        api_key: str | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.api_key = api_key
        self.logger = setup_logger("ingestion.client")

    def _build_headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.api_key and self.api_key != "tu_api_key_aqui":
            headers["Authorization"] = f"Bearer {self.api_key}"
        return headers

    async def fetch_json(
        self,
        client: httpx.AsyncClient,
        endpoint: str,
    ) -> dict[str, Any] | None:
        """Descarga un JSON de forma asíncrona con manejo de reintentos y errores."""
        path = f"/{endpoint.lstrip('/')}"
        url = f"{self.base_url}{path}"

        for attempt in range(1, self.max_retries + 1):
            try:
                response = await client.get(url, headers=self._build_headers())
                status = response.status_code

                if status == 200:
                    data = response.json()
                    if isinstance(data, dict):
                        return data
                    self.logger.error(
                        "Respuesta JSON inesperada en %s (se esperaba dict, llegó %s)",
                        path,
                        type(data).__name__,
                    )
                    return None

                if status in PERMANENT_STATUS_CODES:
                    # Error permanente (ej. 401/403 credenciales o 404 recurso inexistente): no reintenta
                    self.logger.error(
                        "Error permanente HTTP %s en %s: %s",
                        status,
                        path,
                        response.text[:120],
                    )
                    return None

                if status in TRANSIENT_STATUS_CODES:
                    # Error transitorio (ej. 503 de /flaky/<id>): reintenta si quedan intentos
                    if attempt < self.max_retries:
                        wait_time = self.backoff_base * (2 ** (attempt - 1))
                        self.logger.warning(
                            "Error transitorio HTTP %s en %s (intento %s/%s). Reintentando en %.2fs...",
                            status,
                            path,
                            attempt,
                            self.max_retries,
                            wait_time,
                        )
                        await asyncio.sleep(wait_time)
                        continue

                    self.logger.error(
                        "Se agotaron los reintentos (%s) por error transitorio HTTP %s en %s",
                        self.max_retries,
                        status,
                        path,
                    )
                    return None

                # Otros códigos HTTP no previstos
                self.logger.error("Código HTTP no manejado %s en %s", status, path)
                return None

            except (httpx.TimeoutException, httpx.TransportError) as exc:
                # Timeout o caída de red: error transitorio
                if attempt < self.max_retries:
                    wait_time = self.backoff_base * (2 ** (attempt - 1))
                    self.logger.warning(
                        "Fallo de red/timeout (%s) en %s (intento %s/%s). Reintentando en %.2fs...",
                        type(exc).__name__,
                        path,
                        attempt,
                        self.max_retries,
                        wait_time,
                    )
                    await asyncio.sleep(wait_time)
                    continue

                self.logger.error(
                    "Error de conexión persistente tras %s intentos en %s: %s",
                    self.max_retries,
                    path,
                    exc,
                )
                return None

            except ValueError as exc:
                # JSON mal formado
                self.logger.error("JSON inválido recibido desde %s: %s", path, exc)
                return None

        return None

    async def fetch_many(self, endpoints: list[str]) -> list[dict[str, Any] | None]:
        """Abre una sesión asíncrona y consulta múltiples endpoints en paralelo."""
        timeout = httpx.Timeout(self.timeout_seconds)
        async with httpx.AsyncClient(timeout=timeout) as client:
            tasks = [self.fetch_json(client, ep) for ep in endpoints]
            return await asyncio.gather(*tasks)