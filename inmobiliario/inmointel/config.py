"""Carga de configuración (YAML + variables de entorno).

default.yaml  -> valores por defecto versionados
local.yaml    -> personalización del usuario (no versionada)
.env          -> credenciales (no versionadas)
"""
from __future__ import annotations

import copy
import os
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = ROOT / "config"


def _deep_merge(base: dict, over: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def _load_dotenv() -> None:
    env = ROOT / ".env"
    if not env.exists():
        return
    for line in env.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def load_config(overrides: dict | None = None, path: str | Path | None = None) -> dict[str, Any]:
    _load_dotenv()
    cfg = yaml.safe_load((CONFIG_DIR / "default.yaml").read_text(encoding="utf-8"))
    env_path = os.environ.get("INMOINTEL_CONFIG")
    local = Path(path) if path else (Path(env_path) if env_path else CONFIG_DIR / "local.yaml")
    if local.exists():
        cfg = _deep_merge(cfg, yaml.safe_load(local.read_text(encoding="utf-8")) or {})
    if overrides:
        cfg = _deep_merge(cfg, overrides)
    return cfg


def resolve_path(p: str | Path) -> Path:
    p = Path(p)
    return p if p.is_absolute() else ROOT / p


def secret(name: str) -> str | None:
    """Credenciales solo desde variables de entorno / .env (nunca en YAML)."""
    _load_dotenv()
    v = os.environ.get(name)
    return v or None


def save_local_overrides(changes: dict) -> Path:
    """Guarda cambios del usuario (p.ej. pesos de puntuación) en local.yaml."""
    local = CONFIG_DIR / "local.yaml"
    current = {}
    if local.exists():
        current = yaml.safe_load(local.read_text(encoding="utf-8")) or {}
    merged = _deep_merge(current, changes)
    local.write_text(yaml.safe_dump(merged, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return local
