"""API oficial de Idealista (Search API v3.5).

Requiere credenciales que Idealista concede bajo solicitud
(https://developers.idealista.com). Se leen de las variables de entorno
IDEALISTA_API_KEY e IDEALISTA_API_SECRET (fichero .env). La cuota habitual
de las cuentas gratuitas es muy reducida (del orden de 100 peticiones/mes),
por lo que cada consulta se registra y se limita el número de páginas.

No se realiza scraping de la web de Idealista.
"""
from __future__ import annotations

import base64

import requests

from ..config import secret
from ..logging_setup import get_logger
from ..models import DECLARED, Listing
from .base import NEEDS_CREDENTIALS, Source, SourceResult

log = get_logger("idealista")

TOKEN_URL = "https://api.idealista.com/oauth/token"
SEARCH_URL = "https://api.idealista.com/3.5/es/search"

STATUS_MAP = {"good": "buen_estado", "renew": "a_reformar", "newdevelopment": "a_estrenar"}
TYPE_MAP = {"flat": "piso", "penthouse": "piso", "duplex": "piso", "studio": "piso", "chalet": "chalet",
            "countryHouse": "casa", "premises": "local", "garage": "garaje", "office": "local"}


def element_to_listing(e: dict, operation: str) -> Listing:
    dt = (e.get("detailedType") or {}).get("typology") or e.get("propertyType") or ""
    sub = (e.get("detailedType") or {}).get("subTypology") or ""
    ptype = TYPE_MAP.get(sub) or TYPE_MAP.get(dt, "otros")
    lst = Listing(
        source="idealista", external_id=str(e.get("propertyCode")), url=e.get("url", ""),
        operation=operation, property_type=ptype, title=e.get("suggestedTexts", {}).get("title", ""),
        description=e.get("description", ""), price=e.get("price"), surface_built=e.get("size"),
        rooms=e.get("rooms"), baths=e.get("bathrooms"), floor=e.get("floor"), lift=e.get("hasLift"),
        garage=(e.get("parkingSpace") or {}).get("hasParkingSpace"),
        condition=STATUS_MAP.get(e.get("status", ""), None), address=e.get("address", ""),
        municipality=e.get("municipality", ""), province=e.get("province", ""), district=e.get("district", ""),
        lat=e.get("latitude"), lon=e.get("longitude"),
        location_precision="exacta" if e.get("showAddress") else "aproximada",
        photos=[e["thumbnail"]] if e.get("thumbnail") else [], advertiser=(e.get("contactInfo") or {}).get("commercialName", ""),
        raw={"numPhotos": e.get("numPhotos"), "priceInfo": e.get("priceInfo"), "hasVideo": e.get("hasVideo")},
    )
    for k in ("price", "surface_built", "rooms", "baths", "lift", "condition"):
        if getattr(lst, k) is not None:
            lst.provenance[k] = DECLARED
    drop = ((e.get("priceInfo") or {}).get("price") or {}).get("priceDropInfo")
    if drop:
        lst.raw["priceDropInfo"] = drop
    return lst


class IdealistaAPISource(Source):
    name = "idealista"
    label = "Idealista (API oficial)"
    mode = NEEDS_CREDENTIALS
    max_pages = 3

    def available(self):
        if not (secret("IDEALISTA_API_KEY") and secret("IDEALISTA_API_SECRET")):
            return False, "Faltan IDEALISTA_API_KEY / IDEALISTA_API_SECRET (solicítelas en developers.idealista.com)"
        return True, ""

    def _token(self) -> str:
        key, sec = secret("IDEALISTA_API_KEY"), secret("IDEALISTA_API_SECRET")
        auth = base64.b64encode(f"{key}:{sec}".encode()).decode()
        r = requests.post(TOKEN_URL, headers={"Authorization": f"Basic {auth}",
                                              "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"},
                          data={"grant_type": "client_credentials", "scope": "read"}, timeout=30)
        r.raise_for_status()
        return r.json()["access_token"]

    def fetch(self, params) -> SourceResult:
        res = SourceResult(self.name)
        ok, why = self.available()
        if not ok:
            res.status = "no_configurada"
            res.message = why
            return res
        center = self.geo.find(params.center or self.cfg["geo"]["default_center"]) if self.geo else None
        if center is None:
            res.status = "error"
            res.errors.append("Centro de búsqueda desconocido")
            return res
        radius_m = int((params.radius_km or self.cfg["geo"]["default_radius_km"]) * 1000)
        try:
            token = self._token()
        except Exception as e:
            res.status = "error"
            res.errors.append(f"Autenticación: {e}")
            return res
        # Venta (con el precio máximo) y alquiler (para comparables, sin límite de precio)
        for operation, op_es, extra in (("sale", "venta", {"maxPrice": int(params.max_price)}), ("rent", "alquiler", {})):
            for page in range(1, self.max_pages + 1):
                data = {"operation": operation, "propertyType": "homes", "center": f"{center.lat},{center.lon}",
                        "distance": min(radius_m, 50000), "maxItems": 50, "numPage": page, "locale": "es",
                        "language": "es", "country": "es", **extra}
                try:
                    r = requests.post(SEARCH_URL, headers={"Authorization": f"Bearer {token}"}, data=data, timeout=30)
                    r.raise_for_status()
                    j = r.json()
                except Exception as e:
                    res.errors.append(f"{operation} pág. {page}: {e}")
                    break
                for e in j.get("elementList", []):
                    res.n_raw += 1
                    res.listings.append(element_to_listing(e, op_es))
                if page >= int(j.get("totalPages", 1)):
                    break
            else:
                res.message += f" {operation}: limitado a {self.max_pages} páginas por cuota;"
        res.status = "ok" if not res.errors else ("parcial" if res.listings else "error")
        # Solo una consulta completa permite detectar retiradas de anuncios
        self.full_snapshot = res.status == "ok" and "limitado" not in res.message
        return res
