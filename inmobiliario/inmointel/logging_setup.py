"""Registro de actividad a fichero rotativo y consola."""
from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler

from .config import resolve_path

_CONFIGURED = False


def setup_logging(cfg: dict) -> logging.Logger:
    global _CONFIGURED
    logger = logging.getLogger("inmointel")
    if _CONFIGURED:
        return logger
    level = getattr(logging, str(cfg["general"].get("log_level", "INFO")).upper(), logging.INFO)
    logger.setLevel(level)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    path = resolve_path(cfg["general"]["log_file"])
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = RotatingFileHandler(path, maxBytes=2_000_000, backupCount=5, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    sh.setLevel(logging.WARNING)
    logger.addHandler(sh)
    _CONFIGURED = True
    return logger


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(f"inmointel.{name}")
