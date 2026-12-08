"""Detección de ineficiencias del mercado.

Distingue el descuento APARENTE (precio frente a valor de mercado estimado)
del descuento AJUSTADO (tras reforma, costes de posesión, reservas por
riesgo y coste temporal del capital). Un precio bajo no es por sí mismo una
oportunidad: las señales se muestran con su evidencia y el usuario decide.
"""
from __future__ import annotations

from datetime import datetime, timezone


def _days_since(iso: str | None) -> int | None:
    if not iso:
        return None
    try:
        d = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - d).days
    except Exception:
        return None


def price_drops(history: list[dict]) -> dict:
    prices = [h["price"] for h in history if h.get("price")]
    drops, total = 0, 0.0
    for a, b in zip(prices, prices[1:]):
        if b < a:
            drops += 1
    if len(prices) >= 2 and prices[0]:
        total = prices[-1] / prices[0] - 1
    return {"n_drops": drops, "total_change": total, "n_observations": len(prices)}


def detect(prop: dict, value: dict, rent: dict, reno: dict, special_cost: float, special_months: float,
           history: list[dict], zone: dict, cfg: dict, price: float | None, discount_rate: float) -> dict:
    sig = []
    out = {"signals": sig}
    v = value.get("value")
    if price and v:
        apparent = 1 - price / v
        out["apparent_discount"] = apparent
        reno_cost = reno.get("cost") or 0
        post_value = v * (1 + (reno.get("value_uplift") or 0))
        months = special_months + (reno.get("months") or 0)
        time_cost = (price + reno_cost + special_cost) * discount_rate * months / 12
        total_in = price + reno_cost + special_cost + time_cost
        out["adjusted_discount"] = 1 - total_in / post_value
        out["adjusted_breakdown"] = {"precio": price, "reforma": reno_cost, "costes_especiales": special_cost,
                                     "coste_temporal_capital": time_cost, "valor_post_reforma": post_value}
        if apparent >= 0.10:
            sig.append(f"Precio {apparent:.0%} inferior al valor estimado de comparables (descuento aparente)")
        if out["adjusted_discount"] >= 0.10:
            sig.append(f"Descuento ajustado por costes, riesgos y tiempo: {out['adjusted_discount']:.0%}")
        if reno_cost and post_value - v > reno_cost:
            sig.append("La reforma estimada crea más valor del que cuesta")
    first = prop.get("first_seen") or prop.get("published_at")
    dom = _days_since(prop.get("published_at")) or _days_since(prop.get("first_seen"))
    out["days_on_market"] = dom
    if dom is not None and dom > 120:
        sig.append(f"Anuncio antiguo: {dom} días en el mercado (posible margen de negociación)")
    pdrop = price_drops(history)
    out["price_history"] = pdrop
    if pdrop["n_drops"] >= 1:
        sig.append(f"{pdrop['n_drops']} bajada(s) de precio ({pdrop['total_change']:+.1%} acumulado)")
    prices = [p for p in prop.get("prices", []) if p[1]]
    if len({p[0] for p in prices}) >= 2:
        lo, hi = min(p[1] for p in prices), max(p[1] for p in prices)
        if lo and (hi - lo) / lo >= 0.02:
            out["cross_source_spread"] = (hi - lo) / lo
            sig.append(f"Publicado en varias fuentes con precios distintos ({lo:,.0f} – {hi:,.0f} €)")
    n_photos = prop.get("n_photos")
    desc_len = prop.get("description_len", 0)
    if prop.get("operation") != "subasta" and ((n_photos is not None and n_photos < 5) or desc_len < 200):
        sig.append("Comercialización deficiente (pocas fotos o descripción escasa): menor competencia potencial")
    if "bancario" in prop.get("flags", {}):
        sig.append("Activo bancario / de servicer: suele admitir descuentos y financiación propia")
    rooms = prop.get("rooms")
    central = (rent.get("monthly") or {}).get("central")
    if rooms and rooms >= 3 and central and price:
        room_income = central * cfg["rental"]["room_rental_premium"]
        y = room_income * 12 / price
        out["room_rental_gross_yield"] = y
        if y >= 0.09:
            sig.append(f"Alquiler por habitaciones: rentabilidad bruta potencial {y:.1%} (prima supuesta ×{cfg['rental']['room_rental_premium']})")
    if zone.get("gross_yield_zone") and zone["gross_yield_zone"] >= 0.065:
        sig.append(f"Zona con relación alquiler/precio elevada (rentabilidad bruta media {zone['gross_yield_zone']:.1%})")
    solvable = [k for k in ("con_inquilino", "cargas", "problema_registral", "sin_ascensor", "reforma") if k in prop.get("flags", {})]
    if solvable:
        sig.append("Problemas potencialmente solucionables que penalizan el precio: " + ", ".join(solvable))
    return out
