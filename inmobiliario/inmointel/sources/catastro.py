"""Dirección General del Catastro: servicios web públicos (OVC).

Permite contrastar con una fuente oficial los datos declarados en el
anuncio: uso, superficie construida catastral y año de construcción, a partir
de la referencia catastral o de unas coordenadas.
Documentación: https://ovc.catastro.meh.es/ovcservweb/ovcswlocalizacionrc/
"""
from __future__ import annotations

import re
import time
import xml.etree.ElementTree as ET

import requests

from ..logging_setup import get_logger

log = get_logger("catastro")

DNPRC = "https://ovc.catastro.meh.es/OVCServWeb/OVCWcfCallejero/COVCCallejero.svc/json/Consulta_DNPRC"
RCCOOR = "https://ovc.catastro.meh.es/ovcservweb/OVCSWLocalizacionRC/OVCCoordenadas.asmx/Consulta_RCCOOR"
NS = {"c": "http://www.catastro.meh.es/"}


def parse_dnprc(j: dict) -> list[dict]:
    """Inmuebles de una referencia (parcela de 14 o inmueble de 20 caracteres)."""
    res = j.get("consulta_dnprcResult", {})
    items = []
    lst = (res.get("lrcdnp") or {}).get("rcdnp") or []
    if not lst and res.get("bico"):
        b = res["bico"]
        lst = [{"rc": b["bi"]["idbi"]["rc"], "dt": b["bi"]["dt"], "debi": b["bi"].get("debi", {})}]
    for it in lst:
        rc = it.get("rc", {})
        debi = it.get("debi", {})
        loint = (((it.get("dt") or {}).get("locs") or {}).get("lous") or {}).get("lourb", {}).get("loint", {})
        items.append({
            "rc": "".join(rc.get(k, "") for k in ("pc1", "pc2", "car", "cc1", "cc2")),
            "uso": debi.get("luso"), "superficie": float(debi["sfc"]) if debi.get("sfc") else None,
            "anio": int(debi["ant"]) if str(debi.get("ant", "")).isdigit() else None,
            "coef_participacion": debi.get("cpt"),
            "planta": loint.get("pt"), "puerta": loint.get("pu"),
            "municipio": (it.get("dt") or {}).get("nm"),
        })
    return items


def parse_rccoor(xml_text: str) -> str | None:
    root = ET.fromstring(xml_text)
    pc1 = root.find(".//c:pc1", NS)
    pc2 = root.find(".//c:pc2", NS)
    return (pc1.text + pc2.text) if pc1 is not None and pc2 is not None else None


class Catastro:
    def __init__(self, cfg, db=None):
        self.db = db
        self.headers = {"User-Agent": cfg["general"]["user_agent"]}
        self._last = 0.0

    def _get(self, url, params):
        wait = 0.5 - (time.time() - self._last)
        if wait > 0:
            time.sleep(wait)
        r = requests.get(url, params=params, headers=self.headers, timeout=30)
        self._last = time.time()
        r.raise_for_status()
        return r

    def by_reference(self, rc: str) -> list[dict]:
        rc = re.sub(r"\s", "", rc or "").upper()
        if len(rc) < 14:
            return []
        key = f"catastro:rc:{rc}"
        if self.db is not None and (c := self.db.cache_get(key)) is not None:
            return c
        try:
            items = parse_dnprc(self._get(DNPRC, {"RefCat": rc}).json())
        except Exception as e:
            log.warning("Catastro RC %s: %s", rc, e)
            return []
        if self.db is not None:
            self.db.cache_set(key, items)
        return items

    def by_coordinates(self, lat: float, lon: float) -> str | None:
        key = f"catastro:coor:{lat:.5f},{lon:.5f}"
        if self.db is not None and (c := self.db.cache_get(key)) is not None:
            return c or None
        try:
            rc = parse_rccoor(self._get(RCCOOR, {"SRS": "EPSG:4326", "Coordenada_X": lon, "Coordenada_Y": lat}).text)
        except Exception as e:
            log.warning("Catastro coordenadas: %s", e)
            return None
        if self.db is not None:
            self.db.cache_set(key, rc or "")
        return rc

    def enrich(self, lst) -> dict:
        """Contrasta el anuncio con el Catastro. No sobrescribe datos: añade
        los datos oficiales en lst.raw['catastro'] y marca discrepancias."""
        if not lst.cadastral_ref:
            return {}
        items = self.by_reference(lst.cadastral_ref)
        if not items:
            return {}
        info = {"inmuebles": items}
        if len(items) == 1:
            it = items[0]
            info.update({"superficie_catastral": it["superficie"], "anio_catastral": it["anio"], "uso": it["uso"]})
            if lst.year_built is None and it["anio"]:
                lst.year_built = it["anio"]
                lst.provenance["year_built"] = "observado"
            if lst.surface_built is None and it["superficie"]:
                lst.surface_built = it["superficie"]
                lst.provenance["surface_built"] = "observado"
            elif lst.surface_built and it["superficie"] and abs(lst.surface_built - it["superficie"]) / it["superficie"] > 0.2:
                lst.flags["discrepancia_superficie"] = {
                    "label": f"Superficie anunciada {lst.surface_built:.0f} m² vs catastral {it['superficie']:.0f} m²",
                    "status": "observado", "evidence": "Catastro"}
        lst.raw["catastro"] = info
        return info
