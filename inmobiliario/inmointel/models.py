"""Modelos de datos con trazabilidad (procedencia) de cada dato relevante."""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

# Condición del dato (sección 7 y 18 del pliego)
OBSERVED = "observado"        # confirmado en una fuente oficial o documento
DECLARED = "declarado"        # declarado por el anunciante
INFERRED = "inferido"         # deducido por el programa a partir de texto/datos
ESTIMATED = "estimado"        # calculado mediante un modelo
ASSUMED = "supuesto"          # hipótesis de configuración del usuario
UNKNOWN = "desconocido"

CONFIDENCE_LEVELS = ("alta", "media", "baja", "insuficiente")


def now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


@dataclass
class Datum:
    """Un dato con su procedencia."""
    value: Any
    status: str = UNKNOWN
    source: str = ""
    method: str = ""
    confidence: str = ""
    obtained_at: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    @property
    def known(self) -> bool:
        return self.value is not None and self.status != UNKNOWN


def datum(value, status=None, source="", method="", confidence="", obtained_at="") -> Datum:
    if value is None:
        return Datum(None, UNKNOWN, source, method, confidence, obtained_at)
    return Datum(value, status or DECLARED, source, method, confidence, obtained_at or now_iso())


@dataclass
class Listing:
    """Anuncio (o lote de subasta) tal y como se obtuvo de una fuente."""
    source: str
    external_id: str
    url: str = ""
    operation: str = "venta"           # venta | alquiler | subasta
    property_type: str = "otros"       # piso | casa | chalet | local | garaje | trastero | solar | nave | edificio | otros
    title: str = ""
    description: str = ""
    price: float | None = None         # precio anunciado (venta), renta mensual (alquiler) o puja mínima (subasta)
    surface_built: float | None = None
    surface_useful: float | None = None
    rooms: int | None = None
    baths: int | None = None
    floor: str | None = None
    lift: bool | None = None
    garage: bool | None = None
    storage: bool | None = None
    condition: str | None = None       # a_estrenar | buen_estado | a_reformar | desconocido
    year_built: int | None = None
    energy_cert: str | None = None
    address: str = ""
    municipality: str = ""
    province: str = ""
    district: str = ""
    postal_code: str = ""
    lat: float | None = None
    lon: float | None = None
    location_precision: str = "desconocida"   # exacta | aproximada | municipio | desconocida
    photos: list[str] = field(default_factory=list)
    published_at: str | None = None
    updated_at: str | None = None
    advertiser: str = ""
    is_bank: bool | None = None
    community_fee: float | None = None
    ibi_annual: float | None = None
    cadastral_ref: str = ""
    # Subastas
    auction: dict[str, Any] = field(default_factory=dict)
    # Circunstancias especiales detectadas: {clave: {"status":..., "evidence":...}}
    flags: dict[str, dict] = field(default_factory=dict)
    # Procedencia de los campos: {campo: status}
    provenance: dict[str, str] = field(default_factory=dict)
    fetched_at: str = field(default_factory=now_iso)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def uid(self) -> str:
        return f"{self.source}:{self.external_id}"

    def content_hash(self) -> str:
        payload = json.dumps([self.title, self.description], ensure_ascii=False, sort_keys=True)
        return hashlib.sha1(payload.encode("utf-8")).hexdigest()[:16]

    def to_dict(self) -> dict:
        d = asdict(self)
        d["uid"] = self.uid
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "Listing":
        fields = cls.__dataclass_fields__.keys()
        return cls(**{k: v for k, v in d.items() if k in fields})

    @property
    def price_m2(self) -> float | None:
        s = self.surface_built or self.surface_useful
        if self.price and s and s > 0:
            return self.price / s
        return None


@dataclass
class SearchParams:
    """Parámetros de búsqueda. Solo max_price es obligatorio."""
    max_price: float
    total_budget: float | None = None
    center: str | None = None              # municipio centro (por defecto Toledo)
    radius_km: float | None = None
    municipalities: list[str] = field(default_factory=list)
    postal_codes: list[str] = field(default_factory=list)
    districts: list[str] = field(default_factory=list)
    max_drive_minutes: float | None = None
    polygon: list[list[float]] | None = None   # [[lon, lat], ...]
    equity: float | None = None
    ltv: float | None = None
    interest_rate: float | None = None
    term_years: int | None = None
    strategy: str = "residencial_larga"    # residencial_larga | habitaciones | temporada | estudiantes | turistico
    horizon_years: int = 10
    target_yield: float | None = None      # rentabilidad neta objetivo
    buyer: str = "persona_fisica"          # persona_fisica | sociedad
    property_types: list[str] = field(default_factory=list)  # vacío = todos
    include_auctions: bool = True

    def to_dict(self) -> dict:
        return asdict(self)
