"""Instituto Nacional de Estadística: API JSON Tempus3 (servicios.ine.es).

Indicadores municipales descargados y guardados en market_refs:
- population     : Padrón continuo (tabla "<Provincia>: Población por municipios y sexo")
- income_household / income_person : Atlas de Distribución de Renta de los Hogares (ADRH)
- rent_index     : Índice de Precios de Vivienda en Alquiler (IPVA), municipios >10.000 hab.
                   (procede de declaraciones fiscales: precios EFECTIVOS de contratos)
- tourist_share  : % de viviendas turísticas sobre viviendas censadas (INE VTE)
"""
from __future__ import annotations

import re

import requests

from ..logging_setup import get_logger
from ..models import now_iso
from .base import AUTOMATIC, Source, SourceResult

log = get_logger("ine")

API = "https://servicios.ine.es/wstempus/js/ES"
# Tabla ADRH "Indicadores de renta media y mediana" por provincia (localizada
# el 2026-12-08). Para otras provincias se busca automáticamente.
ADRH_TABLES = {"Toledo": 31241}
IPVA_MUNICIPAL = 59060
VTE_MUNICIPAL = 39366


def _series_value(series: dict) -> tuple[float | None, str | None]:
    data = sorted(series.get("Data", []), key=lambda x: x.get("Anyo") or 0)
    if not data:
        return None, None
    last = data[-1]
    return last.get("Valor"), str(last.get("Anyo"))


def _name(series_name: str) -> str:
    return series_name.split(".")[0].strip()


def _fix_article(n: str) -> str:
    """'Puebla de Montalbán, La' -> 'La Puebla de Montalbán'."""
    m = re.match(r"^(.*), (La|El|Los|Las)$", n)
    return f"{m.group(2)} {m.group(1)}" if m else n


class INESource(Source):
    name = "ine"
    label = "INE (población, renta, alquiler efectivo, vivienda turística)"
    mode = AUTOMATIC

    def __init__(self, cfg, db=None, geo=None, provinces: list[str] | None = None):
        super().__init__(cfg, db, geo)
        self.provinces = provinces or sorted({m.province for m in (geo.municipalities.values() if geo else [])} or {"Toledo"})

    def _get(self, path: str, **params):
        r = requests.get(f"{API}/{path}", params=params, timeout=90)
        r.raise_for_status()
        return r.json()

    def _known(self, name: str) -> bool:
        return self.geo is None or self.geo.find(_fix_article(name)) is not None

    def _canon(self, name: str) -> str:
        n = _fix_article(name)
        return self.geo.canonical_name(n) if self.geo else n

    def population(self, province: str) -> list[dict]:
        tables = self._get("TABLAS_OPERACION/DPOP")
        tid = next((t["Id"] for t in tables if t["Nombre"].startswith(f"{province}: Población por municipios")), None)
        if tid is None:
            return []
        rows = []
        for s in self._get(f"DATOS_TABLA/{tid}", nult=6):
            if ". Total. Total habitantes" not in s["Nombre"]:
                continue
            n = _name(s["Nombre"])
            if n == province and not rows:   # la primera serie es el total provincial
                continue
            if not self._known(n):
                continue
            hist = {str(d["Anyo"]): d["Valor"] for d in s.get("Data", [])}
            v, year = _series_value(s)
            years = sorted(hist)
            growth = None
            if len(years) >= 2 and hist[years[0]]:
                growth = (hist[years[-1]] / hist[years[0]]) ** (1 / (int(years[-1]) - int(years[0]))) - 1
            rows.append({"municipality": self._canon(n), "value": v, "unit": "habitantes", "period": year,
                         "data": {"serie": hist, "crecimiento_anual": growth, "tabla": tid}})
        return rows

    def _adrh_table(self, province: str) -> int | None:
        if province in ADRH_TABLES:
            return ADRH_TABLES[province]
        return None

    def income(self, province: str) -> list[dict]:
        tid = self._adrh_table(province)
        if tid is None:
            return []
        rows = []
        for s in self._get(f"DATOS_TABLA/{tid}", nult=1):
            nm = s["Nombre"]
            if "sección" in nm or "distrito" in nm:
                continue
            kind = None
            if ". Dato base. Renta neta media por hogar" in nm:
                kind = "income_household"
            elif ". Dato base. Renta neta media por persona" in nm:
                kind = "income_person"
            if not kind or not self._known(_name(nm)):
                continue
            v, year = _series_value(s)
            rows.append({"kind": kind, "municipality": self._canon(_name(nm)), "value": v, "unit": "EUR/año",
                         "period": year, "data": {"tabla": tid}})
        return rows

    def rent_index(self) -> list[dict]:
        rows = []
        series = self._get(f"DATOS_TABLA/{IPVA_MUNICIPAL}", nult=6)
        idx = {}
        for s in series:
            n = _name(s["Nombre"])
            if not self._known(n) or n.startswith("Resto"):
                continue
            if ". Índice. Total" in s["Nombre"]:
                idx.setdefault(n, {})["index"] = {str(d["Anyo"]): d["Valor"] for d in s["Data"]}
            elif ". Variación anual. Total" in s["Nombre"]:
                idx.setdefault(n, {})["yoy"] = {str(d["Anyo"]): d["Valor"] for d in s["Data"]}
        for n, d in idx.items():
            yoy = d.get("yoy", {})
            last = max(yoy) if yoy else None
            rows.append({"municipality": self._canon(n), "value": yoy.get(last) if last else None, "unit": "% interanual",
                         "period": last, "data": d})
        return rows

    def tourist_share(self) -> list[dict]:
        rows = {}
        for s in self._get(f"DATOS_TABLA/{VTE_MUNICIPAL}", nult=1):
            n = _name(s["Nombre"])
            if not self._known(n):
                continue
            v, year = _series_value(s)
            # Cuando el nombre coincide con la provincia, la serie municipal va después
            rows[self._canon(n)] = {"municipality": self._canon(n), "value": v, "unit": "% viviendas", "period": year}
        return list(rows.values())

    def fetch(self, params=None) -> SourceResult:
        res = SourceResult(self.name)
        stored = 0
        tasks = []
        for prov in self.provinces:
            tasks.append(("population", lambda p=prov: self.population(p)))
            tasks.append(("income", lambda p=prov: self.income(p)))
        tasks += [("rent_index", self.rent_index), ("tourist_share", self.tourist_share)]
        for kind, fn in tasks:
            try:
                rows = fn()
            except Exception as e:
                res.errors.append(f"{kind}: {e}")
                continue
            for r in rows:
                r.setdefault("obtained_at", now_iso())
                r.setdefault("status", "observado")
            if self.db is not None:
                if kind == "income":
                    for k in ("income_household", "income_person"):
                        sub = [r for r in rows if r["kind"] == k]
                        if sub:
                            self.db.replace_market_refs(k, sub, "INE ADRH")
                else:
                    src = {"population": "INE Padrón", "rent_index": "INE IPVA", "tourist_share": "INE VTE"}[kind]
                    if rows:
                        self.db.replace_market_refs(kind, rows, src)
            stored += len(rows)
        res.n_raw = stored
        res.status = "ok" if not res.errors else ("parcial" if stored else "error")
        res.message = f"{stored} indicadores municipales"
        return res
