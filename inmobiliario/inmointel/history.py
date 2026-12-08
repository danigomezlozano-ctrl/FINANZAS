"""Seguimiento histórico de anuncios y detección de cambios.

Eventos: nuevo, bajada_precio, subida_precio, retirado, reaparicion,
cambio_descripcion, cambio_situacion. La retirada de un anuncio se registra
como tal: NO se interpreta como venta efectiva.
"""
from __future__ import annotations

import json

from .models import Listing

SITUATION_KEYS = ("ocupado", "con_inquilino", "sin_posesion", "cargas", "bancario")


def _situation(lst: Listing) -> str:
    s = sorted(k for k in lst.flags if k in SITUATION_KEYS)
    if lst.auction:
        s.append(f"subasta:{lst.auction.get('estado') or ''}")
    return "|".join(s)


def ingest(db, listings: list[Listing], seen_at: str, complete_sources: set[str] | None = None) -> list[dict]:
    """Guarda anuncios, registra el histórico de precios y devuelve eventos."""
    meta = db.listing_meta()
    events = []
    seen_by_source: dict[str, set] = {}
    for lst in listings:
        seen_by_source.setdefault(lst.source, set()).add(lst.uid)
        old = meta.get(lst.uid)
        if old is None:
            events.append({"uid": lst.uid, "type": "nuevo", "old": None, "new": lst.price})
            db.add_price(lst.uid, lst.price, seen_at)
        else:
            if old["status"] == "retirado":
                events.append({"uid": lst.uid, "type": "reaparicion", "old": old["removed_at"], "new": seen_at})
            if lst.price and old["price"] and abs(lst.price - old["price"]) > 0.5:
                kind = "bajada_precio" if lst.price < old["price"] else "subida_precio"
                events.append({"uid": lst.uid, "type": kind, "old": old["price"], "new": lst.price})
                db.add_price(lst.uid, lst.price, seen_at)
            if old["content_hash"] and old["content_hash"] != lst.content_hash():
                events.append({"uid": lst.uid, "type": "cambio_descripcion", "old": old["content_hash"], "new": lst.content_hash()})
            prev = db.get_listing_row(lst.uid)
            if prev is not None:
                try:
                    prev_l = Listing.from_dict(json.loads(prev["data"]))
                    if _situation(prev_l) != _situation(lst):
                        events.append({"uid": lst.uid, "type": "cambio_situacion", "old": _situation(prev_l),
                                       "new": _situation(lst)})
                except Exception:
                    pass
        db.upsert_listing(lst, seen_at)
    for src in complete_sources or set():
        seen = seen_by_source.get(src, set())
        for uid, m in meta.items():
            if m["source"] == src and m["status"] == "activo" and uid not in seen:
                db.mark_removed(uid, seen_at)
                events.append({"uid": uid, "type": "retirado", "old": m["price"], "new": None,
                               "note": "anuncio no encontrado en la última consulta completa (no implica venta)"})
    for e in events:
        db.add_event(e["uid"], e["type"], e.get("old"), e.get("new"), seen_at)
    return events
