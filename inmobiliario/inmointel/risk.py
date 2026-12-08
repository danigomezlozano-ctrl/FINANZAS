"""Análisis de sensibilidad, escenarios y simulación Monte Carlo.

La simulación Monte Carlo SOLO se ejecuta cuando hay suficientes comparables
de alquiler para construir una distribución empírica de la renta. El resto de
variables (desocupación, reforma, revalorización, tipos) se muestrean en
rangos configurables y así se indica: las probabilidades resultantes están
condicionadas a esos supuestos y no son frecuencias observadas.
"""
from __future__ import annotations

from dataclasses import asdict, replace

import numpy as np

from .finance import FinInputs, irr, npv, run_model, simulate, sale_at


def _summary(r: dict) -> dict:
    i = r["indicators"]
    return {"net_yield_pre_tax": i["net_yield_pre_tax"], "net_yield_post_tax": i["net_yield_post_tax"],
            "cash_flow_monthly_post_tax": i["cash_flow_monthly_post_tax"], "irr": i["irr"], "dscr": i["dscr"],
            "total_investment": r["total_investment"]}


def sensitivity(base: FinInputs, cfg: dict, occupied: bool = False, renovation: bool = True) -> list[dict]:
    rows = [("Base", base)]
    for p in (0.10, 0.20, 0.30):
        rows.append((f"Alquiler -{p:.0%}", replace(base, rent_monthly=base.rent_monthly * (1 - p))))
    if renovation and base.renovation_cost:
        for p in (0.25, 0.50):
            rows.append((f"Reforma +{p:.0%}", replace(base, renovation_cost=base.renovation_cost * (1 + p),
                                                     renovation_months=base.renovation_months * (1 + p))))
    if base.ltv > 0:
        for pp in (0.01, 0.02):
            rows.append((f"Tipo de interés +{pp * 100:.0f} p.p.", replace(base, interest_rate=base.interest_rate + pp)))
    for m in (3, 6):
        rows.append((f"Desocupación +{m} meses/año", replace(base, vacancy_months=min(base.vacancy_months + m, 12))))
    rows.append(("Impagos 10 % de la renta", replace(base, default_pct=0.10)))
    rows.append(("Derrama extraordinaria 3.000 €", replace(base, special_costs=base.special_costs + 3000)))
    for p in (0.10, 0.20):
        mv = (base.market_value or base.price) * (1 - p)
        rows.append((f"Valor del inmueble -{p:.0%}", replace(base, market_value=mv, appreciation=0.0)))
    if occupied:
        for m in (6, 12):
            rows.append((f"Retraso posesión +{m} meses", replace(base, special_months=base.special_months + m)))
    rows.append(("Cambio fiscal: sin reducción IRPF y +5 p.p.", replace(base, rent_reduction=0.0,
                                                                         marginal_rate=base.marginal_rate + 0.05,
                                                                         corporate_rate=base.corporate_rate + 0.05)))
    out = []
    for name, inp in rows:
        out.append({"escenario": name, **_summary(run_model(inp, cfg))})
    return out


def scenarios(rent: dict, base: FinInputs, cfg: dict, reno: dict | None, occ_scen: dict | None) -> dict:
    """Pesimista / central / optimista combinando las variables principales."""
    ov = cfg["renovation"]["overrun_scenarios"]
    reno_base = (reno or {}).get("eur_m2", 0) * (base.surface or 0)
    out = {}
    for name, rent_key, ovk, vac, app, rate_pp, occ_key in (
            ("pesimista", "conservador", "pesimista", base.vacancy_months + 1.5, 0.0, 0.01, "via_judicial_pesimista"),
            ("central", "central", "central", base.vacancy_months, base.appreciation, 0.0, "via_judicial_central"),
            ("optimista", "optimista", "optimista", max(base.vacancy_months - 0.5, 0), base.appreciation + 0.01, 0.0,
             "acuerdo_voluntario")):
        r = rent.get(rent_key) or base.rent_monthly
        inp = replace(base, rent_monthly=r, vacancy_months=vac, appreciation=app, interest_rate=base.interest_rate + rate_pp,
                      renovation_cost=reno_base * (1 + ov[ovk]) if reno_base else base.renovation_cost)
        if occ_scen:
            sc = occ_scen[occ_key]
            inp = replace(inp, special_months=sc["months"],
                          special_costs=base.special_costs - occ_scen["via_judicial_central"]["cost"] + sc["cost"])
        out[name] = _summary(run_model(inp, cfg))
        out[name]["rent_monthly"] = r
    return out


def monte_carlo(base: FinInputs, cfg: dict, rent_comps: list[dict], iterations: int | None = None,
                occupied: bool = False) -> dict:
    mc = cfg["montecarlo"]
    n_min = mc["min_rent_comparables"]
    if len(rent_comps) < n_min or not base.surface:
        return {"executed": False,
                "reason": f"No se ejecuta: {len(rent_comps)} comparables de alquiler (mínimo {n_min}) o superficie desconocida. "
                          "Presentar probabilidades sin base empírica sería arbitrario."}
    rng = np.random.default_rng(mc["seed"])
    iters = iterations or mc["iterations"]
    vals = np.array([c["eur_m2"] for c in rent_comps])
    w = np.array([c["weight"] for c in rent_comps])
    w = w / w.sum()
    irrs, npvs, cfs = [], [], []
    ov = cfg["renovation"]["overrun_scenarios"]
    for _ in range(iters):
        rent_m2 = rng.choice(vals, p=w) * rng.normal(1.0, 0.03)
        inp = replace(base,
                      rent_monthly=max(rent_m2 * base.surface, 0),
                      vacancy_months=float(rng.uniform(0.25, 2.5)),
                      appreciation=float(rng.uniform(-0.01, 0.03)),
                      renovation_cost=base.renovation_cost * (1 + float(rng.uniform(ov["optimista"], ov["pesimista"]))),
                      interest_rate=base.interest_rate + (float(rng.uniform(0, 0.015)) if base.ltv > 0 else 0),
                      special_months=base.special_months * float(rng.uniform(0.5, 2.0)) if occupied else base.special_months)
        sim = simulate(inp, cfg)
        h = max(1, min(base.horizon, 20))
        s = sale_at(sim, inp, cfg, h)
        flows = [-sim["equity"]] + [y["cf_post_tax"] for y in sim["years"][:h]]
        flows[-1] += s["net_proceeds"]
        v = irr(flows)
        irrs.append(np.nan if v is None else v)
        npvs.append(npv(base.discount_rate, flows))
        stab = min(sim["start_month"] // 12 + 1, 19)
        cfs.append(sim["years"][stab]["cf_post_tax"] / 12)
    a = np.asarray(irrs, dtype=float)
    a_valid = a[~np.isnan(a)]
    n = np.asarray(npvs)
    return {"executed": True, "iterations": iters, "n_rent_comparables": len(rent_comps),
            "irr_p5": float(np.percentile(a_valid, 5)) if len(a_valid) else None,
            "irr_p50": float(np.percentile(a_valid, 50)) if len(a_valid) else None,
            "irr_p95": float(np.percentile(a_valid, 95)) if len(a_valid) else None,
            "prob_irr_negative": float(np.mean(np.nan_to_num(a, nan=-1) < 0)),
            "prob_npv_negative": float(np.mean(n < 0)),
            "prob_cf_negative": float(np.mean(np.asarray(cfs) < 0)),
            "irr_histogram": np.histogram(a_valid, bins=20)[0].tolist() if len(a_valid) else [],
            "irr_bins": np.histogram(a_valid, bins=20)[1].tolist() if len(a_valid) else [],
            "assumptions": "Renta: remuestreo ponderado de comparables (empírico). Desocupación U(0,25-2,5 meses/año), "
                           "revalorización U(-1 %, +3 %), desviación de reforma U(optimista, pesimista), tipos +U(0-1,5 p.p.) "
                           "y retraso de posesión ×U(0,5-2): rangos SUPUESTOS configurables. Probabilidades condicionadas a ellos."}
