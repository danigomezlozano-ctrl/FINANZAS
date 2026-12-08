"""Valoración por comparables: alquiler y valor de mercado.

Método: comparables ponderados por proximidad geográfica, similitud de
superficie, habitaciones, estado y accesibilidad. Se usa la mediana ponderada
del precio por m² (robusta a valores extremos) y los percentiles 25/75 como
escenarios conservador/optimista. Todo resultado declara su método, el número
de comparables, la dispersión y un nivel de confianza.

Distinción precios anunciados / efectivos:
- Los anuncios son precios de OFERTA.
- Las referencias importadas de contratos (MIVAU/SERPAVI) o escrituras
  (Notariado/Registradores) son precios EFECTIVOS y se muestran aparte.
- Sin referencias efectivas, el valor de cierre se estima aplicando el
  descuento de negociación configurado (marcado como supuesto).
"""
from __future__ import annotations

import math
from datetime import datetime
from statistics import median

import numpy as np

from .geo import haversine_km, norm
from .models import ASSUMED, ESTIMATED, OBSERVED, Listing
from .normalize import is_residential

RES_GROUP = {"piso": "vivienda", "casa": "vivienda", "chalet": "vivienda"}


def group_of(ptype: str) -> str:
    return RES_GROUP.get(ptype, ptype)


def weighted_quantile(values, weights, q: float) -> float:
    v = np.asarray(values, dtype=float)
    w = np.asarray(weights, dtype=float)
    idx = np.argsort(v)
    v, w = v[idx], w[idx]
    cw = np.cumsum(w) - 0.5 * w
    cw /= w.sum()
    return float(np.interp(q, cw, v))


def confidence_level(n: int, cv: float | None, cfg: dict) -> str:
    th = cfg["valuation"]["confidence_thresholds"]
    if n >= th["alta"] and (cv is None or cv < 0.25):
        return "alta"
    if n >= th["media"] and (cv is None or cv < 0.40):
        return "media"
    if n >= th["baja"]:
        return "baja"
    return "insuficiente"


def _surface(l: Listing) -> float | None:
    return l.surface_built or (l.surface_useful * 1.15 if l.surface_useful else None)


def _distance(a: Listing, b: Listing, geo) -> float | None:
    la, lo, _ = geo.locate(a) if geo else (a.lat, a.lon, "")
    lb, lob, _ = geo.locate(b) if geo else (b.lat, b.lon, "")
    if None in (la, lo, lb, lob):
        return 0.0 if norm(a.municipality) == norm(b.municipality) and a.municipality else None
    d = haversine_km(la, lo, lb, lob)
    return d


def select_comparables(subject: Listing, pool: list[Listing], cfg: dict, geo=None,
                       exclude_property: str | None = None) -> list[dict]:
    vc = cfg["valuation"]
    s0 = _surface(subject)
    g0 = group_of(subject.property_type)
    out = []
    for c in pool:
        if c.uid == subject.uid or not c.price or c.price <= 0:
            continue
        if exclude_property and c.raw.get("_property_id") == exclude_property:
            continue
        if group_of(c.property_type) != g0:
            continue
        sc = _surface(c)
        if not sc:
            continue
        d = _distance(subject, c, geo)
        same_muni = norm(subject.municipality) == norm(c.municipality) and bool(subject.municipality)
        if d is None or (d > vc["comparables_radius_km"] and not same_muni):
            continue
        w = 1.0 / (1.0 + d)
        if same_muni:
            w *= 1.3
        if s0:
            ratio = sc / s0
            if abs(math.log(ratio)) > math.log(1 + vc["surface_tolerance"]):
                continue
            w *= math.exp(-2.0 * abs(math.log(ratio)))
        if subject.rooms is not None and c.rooms is not None:
            w *= 1.0 if subject.rooms == c.rooms else (0.75 if abs(subject.rooms - c.rooms) == 1 else 0.45)
        if subject.property_type != c.property_type:
            w *= 0.7
        if subject.condition and c.condition and subject.condition != "desconocido" and c.condition != "desconocido":
            w *= 1.0 if subject.condition == c.condition else 0.75
        if subject.lift is not None and c.lift is not None and subject.lift != c.lift:
            w *= 0.85
        if c.raw.get("_status") == "retirado":
            w *= 0.6   # anuncio retirado: dato más antiguo
        out.append({"listing": c, "weight": w, "distance_km": round(d, 2), "eur_m2": c.price / sc, "surface": sc})
    out.sort(key=lambda x: -x["weight"])
    return out[: vc["max_comparables"]]


def _stats(comps: list[dict]) -> dict:
    vals = [c["eur_m2"] for c in comps]
    ws = [c["weight"] for c in comps]
    med = weighted_quantile(vals, ws, 0.5)
    p25 = weighted_quantile(vals, ws, 0.25)
    p75 = weighted_quantile(vals, ws, 0.75)
    mean = float(np.average(vals, weights=ws))
    sd = float(np.sqrt(np.average((np.asarray(vals) - mean) ** 2, weights=ws)))
    return {"median_m2": med, "p25_m2": p25, "p75_m2": p75, "p10_m2": weighted_quantile(vals, ws, 0.10),
            "p90_m2": weighted_quantile(vals, ws, 0.90), "cv": sd / mean if mean else None, "n": len(comps)}


def _refs(market_refs: dict, kind: str, municipality: str) -> dict | None:
    rows = [r for r in market_refs.get(kind, []) if norm(r.get("municipality")) == norm(municipality) and r.get("value")]
    if not rows:
        return None
    rows.sort(key=lambda r: str(r.get("period") or ""))
    return rows[-1]


def days_to_rent(municipality: str, rentals: list[Listing], cfg: dict) -> dict:
    """Tiempo de comercialización observado: días entre la primera y la última
    vez que se vio un anuncio de alquiler retirado (la retirada NO implica
    necesariamente que se alquilara: se indica)."""
    durations = []
    for r in rentals:
        if norm(r.municipality) != norm(municipality) or r.raw.get("_status") != "retirado":
            continue
        try:
            a = datetime.fromisoformat(str(r.raw.get("_first_seen")))
            b = datetime.fromisoformat(str(r.raw.get("_removed_at")))
            durations.append(max(1, (b - a).days))
        except Exception:
            continue
    if len(durations) >= 5:
        return {"days": float(median(durations)), "n": len(durations), "status": ESTIMATED,
                "method": "mediana de días en mercado de anuncios de alquiler retirados (retirada ≠ alquilado)"}
    return {"days": float(cfg["rental"]["default_days_to_rent"]), "n": len(durations), "status": ASSUMED,
            "method": "supuesto de configuración: historial insuficiente"}


def rent_zone_stats(municipality: str, rentals: list[Listing]) -> dict:
    vals = [r.price / _surface(r) for r in rentals if norm(r.municipality) == norm(municipality)
            and r.price and _surface(r) and r.raw.get("_status", "activo") == "activo" and is_residential(r.property_type)]
    if not vals:
        return {"n_offer": 0}
    a = np.asarray(vals)
    return {"n_offer": len(vals), "median_m2": float(np.median(a)), "p25_m2": float(np.percentile(a, 25)),
            "p75_m2": float(np.percentile(a, 75)), "cv": float(a.std() / a.mean()) if len(a) > 1 else None}


def estimate_rent(subject: Listing, rentals: list[Listing], cfg: dict, geo=None, market_refs: dict | None = None,
                  property_id: str | None = None) -> dict:
    market_refs = market_refs or {}
    s0 = _surface(subject)
    out = {"status": "no_estimable", "confidence": "insuficiente", "monthly": {}, "method": "", "comparables": [],
           "advertised": None, "effective_reference": None, "notes": []}
    if not is_residential(subject.property_type) and subject.property_type not in ("local", "garaje", "trastero", "nave"):
        out["notes"].append("Tipología sin mercado de alquiler residencial comparable (solar/edificio/otros)")
    eff = _refs(market_refs, "rent_effective_m2", subject.municipality)
    if eff:
        out["effective_reference"] = {"eur_m2": eff["value"], "period": eff.get("period"), "source": eff.get("source"),
                                      "status": OBSERVED}
    comps = select_comparables(subject, rentals, cfg, geo, exclude_property=property_id)
    out["n_comparables"] = len(comps)
    if comps and s0:
        st = _stats(comps)
        conf = confidence_level(st["n"], st["cv"], cfg)
        out.update({"status": ESTIMATED, "confidence": conf, "stats": st,
                    "method": f"Mediana ponderada de {st['n']} comparables de alquiler (oferta anunciada), P25/P75 como escenarios"})
        central = st["median_m2"] * s0
        cons, opt = st["p25_m2"] * s0, st["p75_m2"] * s0
        if st["n"] < cfg["valuation"]["min_comparables"]:
            cons, opt = central * 0.85, central * 1.10
            out["notes"].append("Pocos comparables: escenarios ±15/10 % sobre la mediana (supuesto)")
        out["advertised"] = {"eur_m2": st["median_m2"], "monthly": central}
        if eff:
            # Mezcla con la referencia efectiva: el escenario conservador no supera la referencia de contratos
            eff_monthly = eff["value"] * s0
            out["notes"].append(f"Referencia de contratos ({eff.get('source')}): {eff['value']:.2f} €/m²")
            cons = min(cons, eff_monthly)
            central = (central + eff_monthly) / 2
        out["monthly"] = {"conservador": cons, "central": central, "optimista": opt}
        out["eur_m2"] = central / s0
        out["comparables"] = [{"uid": c["listing"].uid, "url": c["listing"].url, "municipality": c["listing"].municipality,
                               "price": c["listing"].price, "surface": c["surface"], "rooms": c["listing"].rooms,
                               "eur_m2": round(c["eur_m2"], 2), "distance_km": c["distance_km"],
                               "weight": round(c["weight"], 3)} for c in comps]
    elif eff and s0:
        m = eff["value"] * s0
        out.update({"status": OBSERVED, "confidence": "media",
                    "method": f"Referencia oficial de alquiler efectivo ({eff.get('source')}) × superficie",
                    "monthly": {"conservador": m * 0.9, "central": m, "optimista": m * 1.1}, "eur_m2": eff["value"]})
        out["notes"].append("Sin comparables de oferta: escenarios ±10 % (supuesto)")
    else:
        assumed = _refs(market_refs, "rent_assumed_m2", subject.municipality)
        if assumed and s0:
            m = assumed["value"] * s0
            out.update({"status": ASSUMED, "confidence": "insuficiente",
                        "method": "Hipótesis de alquiler €/m² introducida por el usuario (no es dato de mercado)",
                        "monthly": {"conservador": m * 0.9, "central": m, "optimista": m * 1.1}, "eur_m2": assumed["value"]})
        else:
            out["notes"].append("Sin comparables de alquiler ni referencias: importe anuncios de alquiler de la zona "
                                "o referencias SERPAVI para estimar la renta")
            if not s0:
                out["notes"].append("Superficie desconocida")
    zone = rent_zone_stats(subject.municipality, rentals)
    out["zone"] = zone
    out["days_to_rent"] = days_to_rent(subject.municipality, rentals, cfg)
    return out


def estimate_value(subject: Listing, sales: list[Listing], cfg: dict, geo=None, market_refs: dict | None = None,
                   property_id: str | None = None) -> dict:
    """Valor de mercado estimado (precio de cierre) del inmueble en su estado actual."""
    market_refs = market_refs or {}
    vc = cfg["valuation"]
    s0 = _surface(subject)
    out = {"status": "no_estimable", "confidence": "insuficiente", "value": None, "range": None, "method": "",
           "comparables": [], "notes": []}
    comps = select_comparables(subject, sales, cfg, geo, exclude_property=property_id)
    eff = _refs(market_refs, "sale_effective_m2", subject.municipality)
    appr = _refs(market_refs, "sale_appraisal_m2", subject.municipality)
    cond_adj = vc["condition_adjustment"].get(subject.condition or "desconocido", 0.0)
    if comps and s0:
        st = _stats(comps)
        # Los comparables son mayoritariamente de estado medio: se ajusta por el estado del sujeto
        asking = st["median_m2"] * s0 * (1 + cond_adj)
        if eff:
            closing = eff["value"] * s0 * (1 + cond_adj)
            disc_status = OBSERVED
            method_c = f"precio escriturado de referencia ({eff.get('source')})"
            implied_discount = 1 - eff["value"] / st["median_m2"] if st["median_m2"] else None
            out["implied_negotiation_discount"] = implied_discount
        else:
            closing = asking * (1 - vc["asking_to_closing_discount"])
            disc_status = ASSUMED
            method_c = f"descuento de negociación supuesto del {vc['asking_to_closing_discount']:.0%}"
        conf = confidence_level(st["n"], st["cv"], cfg)
        out.update({
            "status": ESTIMATED, "confidence": conf, "stats": st, "asking_value": asking, "value": closing,
            "eur_m2": closing / s0, "range": (st["p25_m2"] * s0 * (1 + cond_adj), st["p75_m2"] * s0 * (1 + cond_adj)),
            "closing_basis_status": disc_status,
            "method": f"Mediana ponderada de {st['n']} comparables en venta, ajuste por estado {cond_adj:+.0%}; cierre: {method_c}",
            "comparables": [{"uid": c["listing"].uid, "url": c["listing"].url, "municipality": c["listing"].municipality,
                             "price": c["listing"].price, "surface": c["surface"], "rooms": c["listing"].rooms,
                             "eur_m2": round(c["eur_m2"], 1), "distance_km": c["distance_km"],
                             "weight": round(c["weight"], 3)} for c in comps]})
    elif (eff or appr) and s0:
        ref = eff or appr
        v = ref["value"] * s0 * (1 + cond_adj)
        out.update({"status": OBSERVED if eff else ESTIMATED, "confidence": "baja", "value": v, "eur_m2": v / s0,
                    "range": (v * 0.85, v * 1.15),
                    "method": f"Referencia oficial municipal €/m² ({ref.get('source')}) × superficie, ajuste estado {cond_adj:+.0%}"})
        out["notes"].append("Referencia municipal media: no recoge la ubicación concreta ni la calidad")
    else:
        out["notes"].append("Sin comparables de venta ni referencias oficiales importadas")
    if appr and out.get("value"):
        out["appraisal_reference"] = {"eur_m2": appr["value"], "period": appr.get("period"), "source": appr.get("source")}
    return out


def leave_one_out(pool: list[Listing], cfg: dict, geo=None, max_n: int = 300) -> dict:
    """Validación retrospectiva del modelo de comparables: predice cada anuncio
    a partir de los demás y mide el error porcentual absoluto."""
    errors = []
    sample = [l for l in pool if l.price and _surface(l)][:max_n]
    for l in sample:
        comps = select_comparables(l, [c for c in sample if c.uid != l.uid], cfg, geo)
        if len(comps) < 3:
            continue
        pred = _stats(comps)["median_m2"] * _surface(l)
        errors.append(abs(pred - l.price) / l.price)
    if not errors:
        return {"n": 0, "mape": None, "median_ape": None, "note": "datos insuficientes para validar"}
    a = np.asarray(errors)
    return {"n": len(errors), "mape": float(a.mean()), "median_ape": float(np.median(a)),
            "within_10pct": float((a <= 0.10).mean()), "within_20pct": float((a <= 0.20).mean())}
