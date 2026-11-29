from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from src.logger_config import setup_logger


class DataParser:
    """Valida, limpia y normaliza registros JSON crudos provenientes de la API."""

    def __init__(self) -> None:
        self.logger = setup_logger("ingestion.parser")

    def parse_record(self, raw: dict[str, Any] | None, source_endpoint: str) -> dict[str, Any] | None:
        """Transforma un diccionario crudo en un registro limpio o devuelve None si es inválido."""
        if raw is None:
            return None

        if "id" not in raw:
            self.logger.warning("Registro omitido en %s por falta de campo 'id'", source_endpoint)
            return None

        title = str(raw.get("title", "")).strip()
        body = str(raw.get("body", "")).strip()

        if not title and not body:
            self.logger.warning("Registro id=%s en %s sin contenido útil", raw["id"], source_endpoint)
            return None

        return {
            "record_id": int(raw["id"]),
            "user_id": int(raw["userId"]) if raw.get("userId") is not None else None,
            "title": title,
            "body": body,
            "source_endpoint": source_endpoint,
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        }

    def parse_batch(
        self,
        records: list[dict[str, Any] | None],
        endpoints: list[str],
    ) -> list[dict[str, Any]]:
        """Procesa una lista de respuestas crudas y devuelve solo los registros válidos."""
        parsed_items: list[dict[str, Any]] = []

        for raw, endpoint in zip(records, endpoints):
            cleaned = self.parse_record(raw, endpoint)
            if cleaned is not None:
                parsed_items.append(cleaned)

        self.logger.info(
            "Parseo completado: %s/%s registros válidos",
            len(parsed_items),
            len(records),
        )
        return parsed_items