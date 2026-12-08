"""Importación de referencias de mercado oficiales descargadas por el usuario.

Fichero: data/import/referencias_mercado.csv con columnas
    tipo, municipio, barrio, valor, unidad, periodo, fuente

Tipos admitidos:
    alquiler_efectivo_m2   Alquiler mensual €/m² de contratos (p.ej. MIVAU - Sistema
                           Estatal de Referencia del Precio del Alquiler, datos fiscales)
    venta_efectiva_m2      Precio €/m² escriturado (Portal Estadístico del Notariado,
                           Colegio de Registradores)
    venta_tasacion_m2      Valor tasado €/m² (MIVAU, municipios >25.000 hab.)
    paro                   Paro registrado (SEPE, datos abiertos)
    alquiler_supuesto_m2   Hipótesis propia del usuario (se marca como supuesto)
    riesgo_inundacion      Texto/nivel (SNCZI - MITECO)
    infraestructura        Proyecto confirmado (texto en 'fuente')
"""
from __future__ import annotations

import pandas as pd

from ..config import resolve_path
from ..models import now_iso
from ..normalize import parse_number
from .base import ASSISTED, Source, SourceResult

KIND_MAP = {
    "alquiler_efectivo_m2": "rent_effective_m2",
    "venta_efectiva_m2": "sale_effective_m2",
    "venta_tasacion_m2": "sale_appraisal_m2",
    "paro": "unemployment",
    "alquiler_supuesto_m2": "rent_assumed_m2",
    "riesgo_inundacion": "flood_risk",
    "infraestructura": "infrastructure",
}


class MarketRefImport(Source):
    name = "referencias_mercado"
    label = "Referencias oficiales importadas (MIVAU, Notariado, Registradores, SEPE, SNCZI)"
    mode = ASSISTED

    def fetch(self, params=None) -> SourceResult:
        res = SourceResult(self.name)
        path = resolve_path(self.cfg["general"]["import_dir"]) / "referencias_mercado.csv"
        if not path.exists():
            res.status = "sin_datos"
            res.message = f"No existe {path.name}"
            return res
        df = pd.read_csv(path, sep=None, engine="python", encoding="utf-8-sig")
        df.columns = [c.strip().lower() for c in df.columns]
        groups: dict[tuple, list] = {}
        for i, r in df.iterrows():
            kind = KIND_MAP.get(str(r.get("tipo", "")).strip().lower())
            if not kind:
                res.errors.append(f"fila {i}: tipo desconocido {r.get('tipo')}")
                continue
            fuente = str(r.get("fuente") or "usuario")
            row = {"municipality": str(r.get("municipio") or "").strip(), "district": str(r.get("barrio") or "") or None,
                   "value": parse_number(r.get("valor")), "unit": str(r.get("unidad") or ""),
                   "period": str(r.get("periodo") or ""), "obtained_at": now_iso(),
                   "status": "supuesto" if kind == "rent_assumed_m2" else "observado",
                   "data": {"texto": str(r.get("valor"))}}
            if self.geo is not None:
                row["municipality"] = self.geo.canonical_name(row["municipality"])
            groups.setdefault((kind, fuente), []).append(row)
            res.n_raw += 1
        if self.db is not None:
            for (kind, fuente), rows in groups.items():
                self.db.replace_market_refs(kind, rows, fuente)
        res.status = "ok" if not res.errors else "parcial"
        res.message = f"{res.n_raw} referencias"
        return res
