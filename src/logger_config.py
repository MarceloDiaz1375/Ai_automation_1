from __future__ import annotations

import logging
import sys


def setup_logger(name: str = "ingestion", level: int = logging.INFO) -> logging.Logger:
    """Configura y devuelve un logger con formato estructurado para consola."""
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Evita duplicar mensajes si setup_logger() se llama desde varios módulos
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    # Evita que los registros suban al root logger y se impriman dos veces
    logger.propagate = False
    return logger