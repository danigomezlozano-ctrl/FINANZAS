"""Deduplicación: agrupa anuncios del mismo inmueble publicados en varias
fuentes o varias veces, conservando todas las fuentes y enlaces.

Criterio (conservador para no fusionar inmuebles distintos):
- misma operación y tipología compatible, mismo municipio;
- superficie dentro de ±5 % (si ambas se conocen) y mismas habitaciones;
- y además al menos una señal fuerte: misma referencia catastral, misma
  dirección normalizada, coordenadas a <60 m, o descripción muy similar
  (similitud de Jaccard de trigramas de palabras ≥ 0,5) con precio a ±15 %.
"""
from __future__ import annotations

import hashlib
import re

from .geo import haversine_km, norm
from .models import Listing


def _shingles(text: str, k: int = 3) -> set[str]:
    words = re.findall(r"\w+", norm(text))
    return {" ".join(words[i:i + k]) for i in range(max(0, len(words) - k + 1))}


def jaccard(a: set, b: set) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def _addr(a: str) -> str:
    a = norm(a)
    a = re.sub(r"\b(calle|cl|c/|avenida|av|avda|plaza|pz|paseo|ps|camino|cm)\b", "", a)
    return re.sub(r"\W+", "", a)


def same_property(a: Listing, b: Listing, sh: dict) -> bool:
    if a.uid == b.uid or a.operation != b.operation:
        return False
    if a.auction.get("id") and b.auction.get("id"):
        return a.auction.get("id") == b.auction.get("id") and a.auction.get("lote") == b.auction.get("lote")
    if a.cadastral_ref and b.cadastral_ref and len(a.cadastral_ref) >= 20 and a.cadastral_ref[:20] == b.cadastral_ref[:20]:
        return True
    if norm(a.municipality) != norm(b.municipality) or not a.municipality:
        return False
    res = {"piso", "casa", "chalet"}
    if a.property_type != b.property_type and not (a.property_type in res and b.property_type in res):
        return False
    sa, sb = a.surface_built or a.surface_useful, b.surface_built or b.surface_useful
    if sa and sb and abs(sa - sb) / max(sa, sb) > 0.05:
        return False
    if a.rooms is not None and b.rooms is not None and a.rooms != b.rooms:
        return False
    if not (sa and sb) and a.rooms is None:
        return False  # datos insuficientes para afirmar que es el mismo inmueble
    strong = False
    if a.address and b.address and len(_addr(a.address)) > 6 and _addr(a.address) == _addr(b.address):
        strong = True
    if (a.lat is not None and b.lat is not None and a.location_precision in ("exacta",)
            and b.location_precision in ("exacta",) and haversine_km(a.lat, a.lon, b.lat, b.lon) < 0.06):
        strong = True
    if not strong and a.price and b.price and abs(a.price - b.price) / max(a.price, b.price) <= 0.15:
        if jaccard(sh[a.uid], sh[b.uid]) >= 0.5:
            strong = True
    return strong


def cluster(listings: list[Listing]) -> dict[str, str]:
    """Devuelve {uid: property_id}. property_id estable = hash del uid más antiguo."""
    parent = {l.uid: l.uid for l in listings}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    sh = {l.uid: _shingles(f"{l.title} {l.description}") for l in listings}
    # Bloques por municipio/operación para no comparar todo con todo
    blocks: dict[tuple, list[Listing]] = {}
    for l in listings:
        key = (l.operation, norm(l.municipality)) if not l.auction.get("id") else ("subasta", l.auction["id"])
        blocks.setdefault(key, []).append(l)
    by_rc: dict[str, list[Listing]] = {}
    for l in listings:
        if l.cadastral_ref and len(l.cadastral_ref) >= 20:
            by_rc.setdefault(l.cadastral_ref[:20], []).append(l)
    for group in list(blocks.values()) + list(by_rc.values()):
        for i in range(len(group)):
            for j in range(i + 1, len(group)):
                if same_property(group[i], group[j], sh):
                    ra, rb = find(group[i].uid), find(group[j].uid)
                    if ra != rb:
                        parent[max(ra, rb)] = min(ra, rb)
    out = {}
    for l in listings:
        root = find(l.uid)
        out[l.uid] = "P" + hashlib.sha1(root.encode()).hexdigest()[:10]
    return out


def merge_group(group: list[Listing]) -> dict:
    """Ficha consolidada de un inmueble a partir de sus anuncios.
    Para cada campo se toma el primer valor conocido priorizando fuentes
    oficiales (subastas) y el anuncio más reciente; se conservan todas las
    fuentes, enlaces y precios."""
    order = sorted(group, key=lambda l: (l.operation != "subasta", -(len(l.description or "")), l.fetched_at), reverse=False)
    rep = order[0]
    fields = {}
    for f in ("surface_built", "surface_useful", "rooms", "baths", "floor", "lift", "garage", "storage", "condition",
              "year_built", "energy_cert", "address", "district", "postal_code", "lat", "lon", "community_fee",
              "ibi_annual", "cadastral_ref"):
        for l in order:
            v = getattr(l, f)
            if v not in (None, "", "desconocido"):
                fields[f] = v
                break
    active = [l for l in group if l.raw.get("_status", "activo") == "activo"] or group
    prices = [(l.source, l.price, l.url) for l in active if l.price]
    flags = {}
    for l in group:
        for k, v in l.flags.items():
            flags.setdefault(k, {**v, "sources": []})["sources"].append(l.source)
    photos = []
    for l in group:
        for p in l.photos:
            if p not in photos:
                photos.append(p)
    return {"representative": rep, "fields": fields, "prices": prices,
            "min_price": min((p[1] for p in prices), default=None),
            "max_price": max((p[1] for p in prices), default=None),
            "sources": sorted({l.source for l in group}), "links": [(l.source, l.url) for l in group if l.url],
            "flags": flags, "photos": photos, "n_listings": len(group)}
