"""Utilidades geográficas: catálogo de municipios, distancias, tiempos por
carretera (OSRM), geocodificación (Nominatim) y filtros de ámbito.

Política de uso: Nominatim exige máximo 1 petición/segundo y un User-Agent
identificable; todas las respuestas se guardan en caché local.
"""
from __future__ import annotations

import json
import math
import time
import unicodedata
from dataclasses import dataclass
from pathlib import Path

import requests

from .config import resolve_path
from .logging_setup import get_logger

log = get_logger("geo")


def norm(s: str | None) -> str:
    if not s:
        return ""
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().lower()
    s = s.replace("-", " ").replace("'", " ")
    return " ".join(s.split())


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def point_in_polygon(lon: float, lat: float, poly: list[list[float]]) -> bool:
    """Ray casting; poly = [[lon, lat], ...]."""
    inside = False
    n = len(poly)
    j = n - 1
    for i in range(n):
        xi, yi = poly[i]
        xj, yj = poly[j]
        if ((yi > lat) != (yj > lat)) and (lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi):
            inside = not inside
        j = i
    return inside


@dataclass
class Municipality:
    name: str
    province: str
    ine: str | None
    lat: float | None
    lon: float | None


class Geo:
    def __init__(self, cfg: dict, db=None):
        self.cfg = cfg
        self.db = db
        self.ua = cfg["general"]["user_agent"]
        self._last_nominatim = 0.0
        self.municipalities: dict[str, Municipality] = {}
        path = resolve_path(cfg["geo"]["municipalities_file"])
        if Path(path).exists():
            for m in json.loads(Path(path).read_text(encoding="utf-8")):
                self.municipalities[norm(m["nombre"])] = Municipality(
                    m["nombre"], m.get("provincia", ""), m.get("ine"), m.get("lat"), m.get("lon"))

    # ------------------------------------------------------------ catálogo
    def find(self, name: str | None) -> Municipality | None:
        if not name:
            return None
        key = norm(name)
        if key in self.municipalities:
            return self.municipalities[key]
        if self.db is not None:
            c = self.db.cache_get(f"muni:{key}")
            if c:
                m = Municipality(c["name"], c.get("province", ""), None, c["lat"], c["lon"])
                self.municipalities[key] = m
                return m
        # variantes: "Olías del Rey" vs "Olias", artículos al final ("Puebla, La")
        for k, m in self.municipalities.items():
            if key == k.split(",")[0] or key.replace(" de toledo", "") == k.replace(" de toledo", ""):
                return m
        return None

    def guess_municipality(self, text: str) -> str | None:
        """Busca en un texto el nombre de un municipio del catálogo (el más
        largo y, a igualdad, el que no aparece solo como provincia)."""
        t = " " + norm(text).replace(".", " ").replace(",", " ").replace("/", " ") + " "
        hits = []
        for k, m in self.municipalities.items():
            if f" {k} " in t:
                hits.append((len(k), k, m))
        if not hits:
            return None
        non_prov = [h for h in hits if not (h[1] == "toledo" and (f"({h[1]})" in norm(text) or len(hits) > 1))]
        best = max(non_prov or hits)
        return best[2].name

    def canonical_name(self, name: str | None) -> str:
        m = self.find(name)
        return m.name if m else (name or "").strip().title()

    def ensure(self, name: str, province: str = "") -> Municipality | None:
        """Municipio fuera del catálogo: se geocodifica una vez (Nominatim) y
        se guarda en caché local, sin modificar el catálogo base."""
        if not name or self.find(name):
            return self.find(name)
        if self.db is not None and self.db.cache_get(f"muni_fail:{norm(name)}"):
            return None
        res = self.geocode(f"{name}, {province + ', ' if province else ''}España")
        if not res:
            if self.db is not None:
                self.db.cache_set(f"muni_fail:{norm(name)}", True)
            return None
        m = Municipality(name, province, None, res[0], res[1])
        self.municipalities[norm(name)] = m
        if self.db is not None:
            self.db.cache_set(f"muni:{norm(name)}", {"name": name, "province": province, "lat": m.lat, "lon": m.lon})
        return m

    def add_municipality(self, name: str, province: str = "Toledo", persist: bool = True) -> Municipality | None:
        """Geocodifica un municipio nuevo y lo añade al catálogo."""
        res = self.geocode(f"{name}, {province}, España")
        if not res:
            return None
        m = Municipality(name, province, None, res[0], res[1])
        self.municipalities[norm(name)] = m
        if persist:
            path = resolve_path(self.cfg["geo"]["municipalities_file"])
            data = json.loads(Path(path).read_text(encoding="utf-8")) if Path(path).exists() else []
            data.append({"nombre": name, "provincia": province, "ine": None, "lat": m.lat, "lon": m.lon,
                         "fuente": "Nominatim/OpenStreetMap"})
            Path(path).write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
        return m

    # ------------------------------------------------------------ servicios
    def geocode(self, query: str) -> tuple[float, float] | None:
        key = f"geocode:{norm(query)}"
        if self.db is not None:
            cached = self.db.cache_get(key)
            if cached is not None:
                return tuple(cached) if cached else None
        wait = 1.1 - (time.time() - self._last_nominatim)
        if wait > 0:
            time.sleep(wait)
        try:
            r = requests.get(f"{self.cfg['geo']['nominatim_url']}/search",
                             params={"q": query, "format": "json", "limit": 1, "countrycodes": "es"},
                             headers={"User-Agent": self.ua}, timeout=20)
            self._last_nominatim = time.time()
            r.raise_for_status()
            j = r.json()
            res = (float(j[0]["lat"]), float(j[0]["lon"])) if j else None
        except Exception as e:  # red no disponible, límite de uso...
            log.warning("Geocodificación fallida para %s: %s", query, e)
            return None
        if self.db is not None:
            self.db.cache_set(key, list(res) if res else [])
        return res

    def drive_minutes(self, lat1, lon1, lat2, lon2) -> float | None:
        """Tiempo por carretera (OSRM). Devuelve None si el servicio no responde."""
        key = f"osrm:{lat1:.4f},{lon1:.4f}:{lat2:.4f},{lon2:.4f}"
        if self.db is not None:
            cached = self.db.cache_get(key)
            if cached is not None:
                return cached or None
        try:
            r = requests.get(f"{self.cfg['geo']['osrm_url']}/route/v1/driving/{lon1},{lat1};{lon2},{lat2}",
                             params={"overview": "false"}, headers={"User-Agent": self.ua}, timeout=20)
            r.raise_for_status()
            j = r.json()
            minutes = j["routes"][0]["duration"] / 60.0 if j.get("routes") else None
        except Exception as e:
            log.warning("OSRM no disponible: %s", e)
            return None
        if self.db is not None:
            self.db.cache_set(key, minutes or 0)
        return minutes

    # --------------------------------------------------------------- ámbito
    def locate(self, lst) -> tuple[float | None, float | None, str]:
        """Coordenadas del anuncio o, en su defecto, del centro del municipio."""
        if lst.lat is not None and lst.lon is not None:
            return lst.lat, lst.lon, lst.location_precision if lst.location_precision != "desconocida" else "aproximada"
        m = self.find(lst.municipality)
        if m and m.lat is not None:
            return m.lat, m.lon, "municipio"
        return None, None, "desconocida"

    def scope_check(self, lst, params) -> dict:
        """Evalúa si un anuncio está dentro del ámbito geográfico.

        Devuelve {"inside": True/False/None, "distance_km", "drive_min", "reason"}.
        inside=None significa "no determinable": el inmueble NO se excluye, se
        marca como ubicación no verificada.
        """
        lat, lon, precision = self.locate(lst)
        out = {"inside": None, "distance_km": None, "drive_min": None, "precision": precision, "reason": ""}
        checks = []
        if params.municipalities:
            names = {norm(self.canonical_name(m)) for m in params.municipalities}
            checks.append(norm(self.canonical_name(lst.municipality)) in names if lst.municipality else None)
        if params.postal_codes:
            checks.append(lst.postal_code in params.postal_codes if lst.postal_code else None)
        if params.districts:
            checks.append(norm(lst.district) in {norm(d) for d in params.districts} if lst.district else None)
        center_name = params.center or self.cfg["geo"]["default_center"]
        center = self.find(center_name)
        radius = params.radius_km
        if radius is None and not (params.municipalities or params.postal_codes or params.districts or params.polygon):
            radius = self.cfg["geo"]["default_radius_km"]
        if center and lat is not None:
            out["distance_km"] = round(haversine_km(center.lat, center.lon, lat, lon), 1)
        if radius is not None:
            if out["distance_km"] is None:
                checks.append(None)
            else:
                # tolerancia si solo conocemos el centro del municipio
                tol = 2.0 if precision == "municipio" else 0.0
                checks.append(out["distance_km"] <= radius + tol)
        if params.polygon:
            checks.append(point_in_polygon(lon, lat, params.polygon) if lat is not None else None)
        if params.max_drive_minutes and center and lat is not None:
            mins = self.drive_minutes(center.lat, center.lon, lat, lon)
            out["drive_min"] = round(mins, 1) if mins else None
            checks.append(None if mins is None else mins <= params.max_drive_minutes)
        elif params.max_drive_minutes:
            checks.append(None)
        if any(c is False for c in checks):
            out["inside"] = False
            out["reason"] = "fuera del ámbito seleccionado"
        elif checks and all(c is True for c in checks):
            out["inside"] = True
        elif not checks:
            out["inside"] = True
        else:
            out["inside"] = None
            out["reason"] = "ubicación insuficiente para verificar el ámbito"
        return out
