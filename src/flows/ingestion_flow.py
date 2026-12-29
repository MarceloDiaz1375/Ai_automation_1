from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from prefect import flow, get_run_logger, task
from prefect.tasks import exponential_backoff

from src.ingestion.client import DataCollector
from src.ingestion.parser import DataParser
from src.ingestion.storage import TempStorage

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _get_float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _get_int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def build_endpoints() -> list[str]:
    """Construye el lote de endpoints a consultar en la API local."""
    post_ids = list(range(1, 16)) + [999]  # 999 fuerza un 404 controlado
    flaky_ids = [1, 2, 3, 4]               # /flaky simula errores 503
    endpoints = [f"/posts/{post_id}" for post_id in post_ids]
    endpoints.extend(f"/flaky/{flaky_id}" for flaky_id in flaky_ids)
    return endpoints


@task(
    name="fetch_api_data",
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=2),
    retry_jitter_factor=0.2,
    description="Consulta concurrentemente los endpoints de la API usando DataCollector.",
)
async def fetch_data_task(
    endpoints: list[str],
    base_url: str,
    timeout_seconds: float,
    max_retries: int,
    api_key: str | None = None,
) -> list[dict[str, Any] | None]:
    logger = get_run_logger()
    logger.info(
        f"Iniciando tarea de ingesta para {len(endpoints)} endpoints contra {base_url}"
    )

    collector = DataCollector(
        base_url=base_url,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
        api_key=api_key,
    )
    raw_results = await collector.fetch_many(endpoints)

    valid_responses = sum(1 for item in raw_results if item is not None)
    logger.info(
        f"Ingesta finalizada: {valid_responses}/{len(raw_results)} respuestas no nulas"
    )
    return raw_results


@task(
    name="transform_api_data",
    description="Valida, limpia y normaliza los registros crudos usando DataParser.",
)
def transform_data_task(
    raw_results: list[dict[str, Any] | None],
    endpoints: list[str],
) -> list[dict[str, Any]]:
    logger = get_run_logger()
    logger.info(f"Iniciando transformación de {len(raw_results)} registros crudos")

    parser = DataParser()
    cleaned_records = parser.parse_batch(raw_results, endpoints)

    logger.info(
        f"Transformación finalizada: {len(cleaned_records)} registros válidos listos"
    )
    return cleaned_records


@task(
    name="save_results_to_disk",
    description="Persiste los datos limpios en data/ con la fecha de ejecución en el nombre.",
)
def save_results_task(records: list[dict[str, Any]]) -> str:
    logger = get_run_logger()
    run_date = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    filename = f"ingested_{run_date}.json"

    output_dir = PROJECT_ROOT / "data" / "processed"
    storage = TempStorage(base_dir=output_dir)

    logger.info(f"Iniciando guardado de {len(records)} registros en {output_dir / filename}")
    saved_path = storage.save_json(records, filename=filename)
    logger.info(f"Persistencia completada correctamente en: {saved_path}")
    return str(saved_path)


@flow(
    name="async-ingestion-pipeline",
    description="Pipeline orquestado de ingesta, limpieza y persistencia con Prefect 3.0.",
)
async def ingestion_flow() -> str:
    logger = get_run_logger()
    load_dotenv(PROJECT_ROOT / ".env", override=False)

    base_url = os.getenv("API_BASE_URL", "http://127.0.0.1:8000")
    timeout_seconds = _get_float_env("API_TIMEOUT_SECONDS", 5.0)
    max_retries = _get_int_env("MAX_RETRIES", 3)
    api_key = os.getenv("OPENAI_API_KEY")

    endpoints = build_endpoints()
    logger.info("Iniciando Flow 'async-ingestion-pipeline'")

    raw_results = await fetch_data_task(
        endpoints=endpoints,
        base_url=base_url,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
        api_key=api_key,
    )
    cleaned_records = transform_data_task(raw_results, endpoints)
    saved_path = save_results_task(cleaned_records)

    logger.info(f"Flow completado exitosamente. Archivo generado: {saved_path}")
    return saved_path


if __name__ == "__main__":
    asyncio.run(ingestion_flow())
