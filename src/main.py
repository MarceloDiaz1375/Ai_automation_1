from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

from dotenv import load_dotenv

from src.ingestion.client import DataCollector
from src.ingestion.parser import DataParser
from src.ingestion.storage import TempStorage
from src.logger_config import setup_logger

# Raíz del proyecto calculada de forma relativa a src/main.py
PROJECT_ROOT = Path(__file__).resolve().parent.parent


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
    """Construye la lista de endpoints a consultar en paralelo."""
    # 15 posts válidos + 1 post inexistente (404, error permanente) + 4 flaky (503, reintentos)
    post_ids = list(range(1, 16)) + [999]
    flaky_ids = [1, 2, 3, 4]

    endpoints = [f"/posts/{post_id}" for post_id in post_ids]
    endpoints.extend(f"/flaky/{flaky_id}" for flaky_id in flaky_ids)
    return endpoints


async def run_pipeline() -> None:
    """Orquesta la ingesta concurrente, el parseo y el almacenamiento temporal."""
    logger = setup_logger("ingestion.main")
    load_dotenv(PROJECT_ROOT / ".env", override=False)

    base_url = os.getenv("API_BASE_URL", "http://127.0.0.1:8000")
    timeout_seconds = _get_float_env("API_TIMEOUT_SECONDS", 5.0)
    max_retries = _get_int_env("MAX_RETRIES", 3)
    api_key = os.getenv("OPENAI_API_KEY")

    endpoints = build_endpoints()
    logger.info(
        "Iniciando ingesta asíncrona de %s endpoints contra %s",
        len(endpoints),
        base_url,
    )

    collector = DataCollector(
        base_url=base_url,
        timeout_seconds=timeout_seconds,
        max_retries=max_retries,
        api_key=api_key,
    )
    parser = DataParser()
    storage = TempStorage(base_dir=PROJECT_ROOT / "data")

    # Medimos el tiempo de ejecución concurrente con asyncio.gather() dentro de fetch_many
    start_time = time.perf_counter()
    raw_results = await collector.fetch_many(endpoints)
    elapsed_seconds = time.perf_counter() - start_time

    logger.info(
        "Descarga paralela finalizada en %.2f s (%s respuestas recibidas)",
        elapsed_seconds,
        len(raw_results),
    )

    parsed_records = parser.parse_batch(raw_results, endpoints)
    saved_path = storage.save_json(parsed_records, filename="ingested_temp.json")
    logger.info("Pipeline finalizado. Archivo temporal disponible en: %s", saved_path)


if __name__ == "__main__":
    asyncio.run(run_pipeline())