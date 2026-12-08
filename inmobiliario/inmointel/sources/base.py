"""Interfaz común de las fuentes de datos."""
from __future__ import annotations

from dataclasses import dataclass, field

from ..models import Listing

# Modo de integración de cada fuente
AUTOMATIC = "automatica"          # API oficial / datos abiertos, sin intervención
ASSISTED = "asistida"             # el usuario descarga/guarda y el programa importa
LINK_ONLY = "solo_enlace"         # el programa genera enlaces de búsqueda
NEEDS_CREDENTIALS = "requiere_credenciales"


@dataclass
class SourceResult:
    source: str
    listings: list[Listing] = field(default_factory=list)
    status: str = "ok"           # ok | parcial | error | no_configurada | sin_datos
    errors: list[str] = field(default_factory=list)
    message: str = ""
    n_raw: int = 0

    @property
    def n_errors(self) -> int:
        return len(self.errors)


class Source:
    name: str = "base"
    label: str = ""
    mode: str = AUTOMATIC

    def __init__(self, cfg: dict, db=None, geo=None):
        self.cfg = cfg
        self.db = db
        self.geo = geo

    def available(self) -> tuple[bool, str]:
        return True, ""

    def fetch(self, params) -> SourceResult:  # pragma: no cover - interfaz
        raise NotImplementedError
