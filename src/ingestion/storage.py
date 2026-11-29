from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.logger_config import setup_logger


class TempStorage:
    """Gestiona el guardado temporal de datos procesados en la carpeta data/."""

    def __init__(self, base_dir: Path | None = None) -> None:
        # Si no se pasa base_dir, calcula la raíz del proyecto de forma relativa a este archivo:
        # src/ingestion/storage.py -> parents[2] es la raíz del repositorio.
        project_root = Path(__file__).resolve().parents[2]
        self.output_dir = (base_dir or (project_root / "data")).resolve()
        self.logger = setup_logger("ingestion.storage")

    def save_json(self, records: list[dict[str, Any]], filename: str = "ingested_temp.json") -> Path:
        """Guarda los registros en formato JSON dentro de data/ y devuelve la ruta generada."""
        self.output_dir.mkdir(parents=True, exist_ok=True)
        target_path = self.output_dir / filename

        with target_path.open("w", encoding="utf-8") as f:
            json.dump(records, f, ensure_ascii=False, indent=2)

        self.logger.info(
            "Guardados %s registros temporales en %s",
            len(records),
            target_path,
        )
        return target_path