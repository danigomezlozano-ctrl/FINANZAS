"""Puntuación de oportunidades (0-100) con pesos configurables.

La puntuación ordena, NUNCA elimina. Si faltan componentes, la puntuación
se calcula con los disponibles (re-ponderando) y se marca como provisional;
si falta la rentabilidad neta, se indica "no calculable".
"""
from __future__ import annotations

import math

RISK_PENALTIES = {
    "ocupado": 35, "sin_posesion": 30, "proindiviso": 40, "nuda_propiedad": 35, "usufructo": 25, "cargas": 20,
    "problema_registral": 20, "problema_urbanistico": 25, "sin_visita": 10, "subasta": 10, "cesion_remate": 15,
    "sin_financiacion": 5, "discrepancia_superficie": 10, "con_inquilino": 5,
}


def _lin(x, x0, x1):
    if x is None:
        return None
    return max(0.0, min(100.0, (x - x0) / (x1 - x0) * 100))


def components(a: dict) -> dict:
    fin = (a.get("financials") or {}).get("indicators") or {}
    ti = (a.get("financials") or {}).get("total_investment")
    ineff = a.get("inefficiency") or {}
    muni = a.get("municipality_data") or {}
    flags = a.get("flags") or {}
    c = {}
    c["rentabilidad_neta"] = _lin(fin.get("net_yield_pre_tax"), 0.0, 0.08)
    c["descuento"] = _lin(ineff.get("adjusted_discount"), -0.10, 0.30)
    dem = []
    if muni.get("population_growth") is not None:
        dem.append(_lin(muni["population_growth"], -0.01, 0.02))
    if muni.get("rent_index_yoy") is not None:
        dem.append(_lin(muni["rent_index_yoy"], 0.0, 6.0))
    dtr = (a.get("rent") or {}).get("days_to_rent") or {}
    if dtr.get("status") == "estimado":
        dem.append(_lin(-dtr["days"], -120, -10))
    c["demanda_alquiler"] = sum(dem) / len(dem) if dem else None
    cf = fin.get("cash_flow_monthly_post_tax")
    c["flujo_caja"] = _lin(cf / (ti / 100000) if cf is not None and ti else None, -200, 300)
    pen = sum(v for k, v in RISK_PENALTIES.items() if k in flags)
    if (a.get("rent") or {}).get("confidence") in ("insuficiente", None):
        pen += 15
    if (a.get("renovation") or {}).get("level") == "integral":
        pen += 10
    c["riesgo"] = max(0.0, 100.0 - pen)
    pop = muni.get("population")
    liq = None
    if pop:
        liq = _lin(math.log10(pop), 3.0, 5.0)
        if a.get("property_type") in ("piso",):
            liq = min(100, liq + 10)
        if a.get("operation") == "subasta" or "proindiviso" in flags:
            liq = max(0, liq - 30)
    c["liquidez"] = liq
    rev = []
    if muni.get("population_growth") is not None:
        rev.append(_lin(muni["population_growth"], -0.005, 0.02))
    if muni.get("rent_index_yoy") is not None:
        rev.append(_lin(muni["rent_index_yoy"], 0.0, 6.0))
    if (a.get("renovation") or {}).get("value_uplift"):
        rev.append(_lin(a["renovation"]["value_uplift"], 0, 0.2))
    c["revalorizacion"] = sum(rev) / len(rev) if rev else None
    return c


def score(a: dict, cfg: dict) -> dict:
    w = cfg["scoring"]["weights"]
    comp = components(a)
    avail = {k: v for k, v in comp.items() if v is not None and w.get(k, 0) > 0}
    wsum = sum(w[k] for k in avail)
    if comp.get("rentabilidad_neta") is None or not wsum:
        partial = sum(w[k] * v for k, v in avail.items()) / wsum if wsum else None
        return {"total": None, "status": "no calculable", "partial_without_yield": partial, "components": comp,
                "note": "Sin rentabilidad estimable (faltan alquiler, precio o superficie). El inmueble sigue visible."}
    total = sum(w[k] * v for k, v in avail.items()) / wsum
    active = [k for k in w if w[k] > 0]
    status = "completa" if len(avail) == len(active) else (
        "provisional" if len(avail) >= cfg["scoring"]["min_components_for_final"] else "provisional (datos escasos)")
    missing = [k for k in active if k not in avail]
    return {"total": round(total, 1), "status": status, "components": comp, "missing": missing}
