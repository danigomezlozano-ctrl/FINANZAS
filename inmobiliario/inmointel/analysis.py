"""Análisis integral de cada inmueble (ficha completa)."""
from __future__ import annotations

import copy
from dataclasses import replace

import numpy as np

from . import inefficiency, risk, scoring, special
from .dedup import merge_group
from .finance import FinInputs, run_model
from .geo import haversine_km, norm
from .models import ASSUMED, DECLARED, ESTIMATED, OBSERVED, UNKNOWN, Listing, SearchParams
from .normalize import is_residential, validate_listing
from .valuation import _surface, estimate_rent, estimate_value, leave_one_out, rent_zone_stats

STRATEGY_LABELS = {
    "residencial_larga": "Alquiler residencial de larga duración",
    "habitaciones": "Alquiler por habitaciones",
    "temporada": "Alquiler de temporada",
    "estudiantes": "Alquiler a estudiantes",
    "turistico": "Alquiler turístico",
}


def municipality_summary(name: str, refs: dict, sales: list[Listing], rentals: list[Listing], geo, cfg) -> dict:
    def ref(kind):
        rows = [r for r in refs.get(kind, []) if norm(r.get("municipality")) == norm(name)]
        rows.sort(key=lambda r: str(r.get("period") or ""))
        return rows[-1] if rows else None
    out = {"municipality": name}
    p = ref("population")
    if p:
        out.update({"population": p["value"], "population_period": p["period"],
                    "population_growth": (p.get("data") or {}).get("crecimiento_anual"), "population_source": p["source"]})
    for k, key in (("income_household", "income_household"), ("income_person", "income_person"),
                   ("tourist_share", "tourist_share"), ("unemployment", "unemployment")):
        r = ref(k)
        if r:
            out[key] = r["value"]
            out[f"{key}_period"] = r.get("period")
    ri = ref("rent_index")
    if ri:
        out["rent_index_yoy"] = ri["value"]
        out["rent_index_period"] = ri["period"]
    for k in ("flood_risk", "infrastructure"):
        rows = [r for r in refs.get(k, []) if norm(r.get("municipality")) == norm(name)]
        if rows:
            out[k] = [(r.get("data") or {}).get("texto") or r.get("value") for r in rows]
    m = geo.find(name) if geo else None
    if m and m.lat:
        c = geo.find(cfg["geo"]["default_center"])
        if c:
            out["distance_toledo_km"] = round(haversine_km(m.lat, m.lon, c.lat, c.lon), 1)
        mad = cfg["geo"]["madrid_reference"]
        out["distance_madrid_km"] = round(haversine_km(m.lat, m.lon, mad["lat"], mad["lon"]), 1)
        out["lat"], out["lon"] = m.lat, m.lon
    sv = [s.price / _surface(s) for s in sales if norm(s.municipality) == norm(name) and s.price and _surface(s)
          and is_residential(s.property_type) and s.raw.get("_status", "activo") == "activo"]
    rz = rent_zone_stats(name, rentals)
    out["n_sale_listings"] = len(sv)
    out["n_rent_listings"] = rz.get("n_offer", 0)
    if sv:
        out["sale_median_m2"] = float(np.median(sv))
    if rz.get("median_m2"):
        out["rent_median_m2"] = rz["median_m2"]
        out["rent_p25_m2"], out["rent_p75_m2"] = rz["p25_m2"], rz["p75_m2"]
    if sv and rz.get("median_m2"):
        out["gross_yield_zone"] = rz["median_m2"] * 12 / float(np.median(sv))
    return out


def _subject(group: list[Listing], merged: dict) -> Listing:
    rep = copy.deepcopy(merged["representative"])
    for k, v in merged["fields"].items():
        setattr(rep, k, v)
    rep.flags = {k: {kk: vv for kk, vv in v.items() if kk != "sources"} for k, v in merged["flags"].items()}
    rep.photos = merged["photos"]
    active_prices = [p[1] for p in merged["prices"]]
    if rep.operation != "subasta" and active_prices:
        rep.price = min(active_prices)
    return rep


def entry_price(subj: Listing) -> float | None:
    """Importe mínimo de entrada (filtro de precio máximo)."""
    if subj.operation == "subasta":
        a = subj.auction
        if a.get("puja_minima"):
            return a["puja_minima"]
        return 0.0 if a.get("sin_puja_minima") or a.get("id", "").startswith("SUB-J") else None
    return subj.price


def analyze(group: list[Listing], ctx: dict) -> dict:
    cfg, params, geo = ctx["cfg"], ctx["params"], ctx["geo"]
    merged = merge_group(group)
    subj = _subject(group, merged)
    pid = group[0].raw.get("_property_id") or ctx.get("pid_map", {}).get(group[0].uid)
    surface = _surface(subj)
    scope = geo.scope_check(subj, params)
    a: dict = {
        "property_id": pid, "title": subj.title or subj.description[:80], "operation": subj.operation,
        "property_type": subj.property_type, "municipality": subj.municipality or "(desconocido)",
        "district": subj.district, "postal_code": subj.postal_code, "address": subj.address,
        "lat": None, "lon": None, "location_precision": scope["precision"], "scope": scope,
        "sources": merged["sources"], "links": merged["links"], "prices_by_source": merged["prices"],
        "n_listings": merged["n_listings"], "photos": merged["photos"][:20], "n_photos": len(merged["photos"]),
        "description": subj.description, "surface": surface, "surface_built": subj.surface_built,
        "surface_useful": subj.surface_useful, "rooms": subj.rooms, "baths": subj.baths, "floor": subj.floor,
        "lift": subj.lift, "garage": subj.garage, "storage": subj.storage, "condition": subj.condition,
        "year_built": subj.year_built, "energy_cert": subj.energy_cert, "advertiser": subj.advertiser,
        "cadastral_ref": subj.cadastral_ref, "published_at": subj.published_at, "updated_at": subj.updated_at,
        "first_seen": min((l.raw.get("_first_seen") or l.fetched_at) for l in group),
        "last_seen": max((l.raw.get("_last_seen") or l.fetched_at) for l in group),
        "listing_status": "activo" if any(l.raw.get("_status", "activo") == "activo" for l in group) else "retirado",
        "flags": merged["flags"], "provenance": subj.provenance, "validation_warnings": validate_listing(subj),
        "catastro": subj.raw.get("catastro"),
    }
    lat, lon, _ = geo.locate(subj)
    a["lat"], a["lon"] = lat, lon
    a["price"] = subj.price
    a["entry_price"] = entry_price(subj)
    a["price_m2"] = subj.price / surface if subj.price and surface else None
    # --------------------------------------------------- mercado de alquiler
    rent = estimate_rent(subj, ctx["rentals"], cfg, geo, ctx["refs"], property_id=pid)
    a["rent"] = rent
    value = estimate_value(subj, ctx["sales"], cfg, geo, ctx["refs"], property_id=pid)
    a["value"] = value
    muni = ctx["muni_cache"].get(norm(subj.municipality))
    if muni is None and subj.municipality:
        muni = municipality_summary(subj.municipality, ctx["refs"], ctx["sales"], ctx["rentals"], geo, cfg)
        ctx["muni_cache"][norm(subj.municipality)] = muni
    a["municipality_data"] = muni or {}
    # --------------------------------------------------- situaciones especiales
    reno = special.renovation_assessment(subj, cfg, surface)
    occ = special.occupation_assessment(subj, cfg, surface)
    auc = special.auction_assessment(subj, cfg) if subj.operation == "subasta" else None
    a["renovation"], a["occupation"], a["auction"] = reno, occ, auc
    special_costs, special_months = 0.0, 0.0
    if occ.get("applies"):
        sc = occ["scenarios"][occ["central"]]
        special_costs += sc["cost"]
        special_months += sc["months"]
    if auc:
        special_costs += auc["extra_legal_costs"] + auc["charges_reserve"]
        special_costs += cfg["acquisition_costs"]["legal_due_diligence_special"]
    elif any(k in subj.flags for k in ("proindiviso", "nuda_propiedad", "cargas", "problema_registral")):
        special_costs += cfg["acquisition_costs"]["legal_due_diligence_special"]
    # --------------------------------------------------- modelo financiero
    acq_price = auc["assumed_price"] if auc else subj.price
    a["acquisition_price_assumed"] = acq_price
    a["acquisition_price_basis"] = auc["price_basis"] if auc else "precio anunciado (mínimo entre fuentes activas)"
    share = (auc or {}).get("ownership_share")
    model_notes = []
    central_rent = (rent.get("monthly") or {}).get("central")
    strategy = params.strategy or "residencial_larga"
    if strategy in ("habitaciones", "estudiantes") and central_rent:
        if subj.rooms and subj.rooms >= 3:
            central_rent *= cfg["rental"]["room_rental_premium"]
            model_notes.append(f"Ingresos por habitaciones = renta completa × {cfg['rental']['room_rental_premium']} (supuesto)")
        else:
            model_notes.append("Menos de 3 habitaciones: se modela como alquiler completo")
    elif strategy == "temporada" and central_rent:
        central_rent *= cfg["rental"]["seasonal_premium"]
        model_notes.append(f"Alquiler de temporada: renta × {cfg['rental']['seasonal_premium']} y +2 meses de desocupación (supuesto)")
    elif strategy == "turistico":
        model_notes.append("Alquiler turístico no modelado: requiere datos de ocupación y tarifa diaria y licencia. "
                           + cfg["rental"]["tourist_note"] + " Se muestra la renta residencial.")
    a["strategy"] = STRATEGY_LABELS.get(strategy, strategy)
    fin = None
    if share is not None and share < 1:
        model_notes.append("Participación indivisa: no se calcula rentabilidad de alquiler (no hay uso exclusivo).")
    elif not acq_price or not central_rent:
        if not acq_price:
            model_notes.append("Precio de adquisición desconocido" + (f": {auc['price_basis']}" if auc else ""))
        if not central_rent:
            model_notes.append("Alquiler no estimable")
    else:
        oc = cfg["operating_costs"]
        tx = cfg["taxes"]
        fin_cfg = cfg["financing"]
        comm = subj.community_fee if subj.community_fee is not None else oc["community_monthly"].get(
            subj.property_type, oc["community_monthly"]["otros"])
        ibi = subj.ibi_annual if subj.ibi_annual is not None else acq_price * oc["ibi_pct_of_price"]
        a["cost_provenance"] = {"community": DECLARED if subj.community_fee is not None else ASSUMED,
                                "ibi": DECLARED if subj.ibi_annual is not None else ASSUMED}
        furniture = 0.0
        if strategy in ("habitaciones", "temporada", "estudiantes", "turistico"):
            furniture = cfg["acquisition_costs"]["furniture_per_room"] * max(subj.rooms or 2, 1)
        prov = subj.province or (geo.find(subj.municipality).province if geo.find(subj.municipality) else "")
        mv = None
        if value.get("value"):
            mv = value["value"] * (1 + (reno.get("value_uplift") or 0))
        inp = FinInputs(
            price=acq_price, rent_monthly=central_rent, surface=surface, province=prov or "Toledo",
            property_type=subj.property_type, new_build=subj.condition == "a_estrenar" and "obra nueva" in (subj.description or "").lower(),
            renovation_cost=reno.get("cost") or 0.0, renovation_months=reno.get("months") or 0.0, furniture=furniture,
            special_costs=special_costs, special_months=special_months, community_monthly=comm, ibi_annual=ibi,
            insurance_annual=oc["insurance_annual"], maintenance_pct=oc["maintenance_pct_rent"],
            management_pct=oc["management_pct_rent"], default_pct=oc["default_insurance_pct_rent"],
            vacancy_months=oc["vacancy_months_per_year"] + (2 if strategy == "temporada" else 0),
            extraordinary_pct=oc["extraordinary_pct_rent"],
            ltv=params.ltv if params.ltv is not None else fin_cfg["ltv"],
            interest_rate=params.interest_rate if params.interest_rate is not None else fin_cfg["interest_rate"],
            term_years=params.term_years or fin_cfg["term_years"], buyer=params.buyer,
            marginal_rate=tx["irpf_marginal_rate"], rent_reduction=tx["irpf_rent_reduction"],
            corporate_rate=tx["corporate_tax_rate"], construction_share=tx["construction_value_share"],
            amortization_rate=tx["irpf_building_amortization"] if params.buyer != "sociedad" else tx["corporate_amortization"],
            horizon=params.horizon_years or 10, appreciation=oc["appreciation"], rent_growth=oc["rent_growth"],
            cost_inflation=oc["cost_inflation"], discount_rate=fin_cfg["discount_rate"],
            selling_costs_pct=oc["selling_costs_pct"], plusvalia_pct_gain=tx["plusvalia_municipal_pct_of_gain"],
            market_value=mv, months_before_rent=cfg["acquisition_costs"]["months_before_rent"])
        fin = run_model(inp, cfg, target_yield=params.target_yield)
        fin["years"] = fin["years"][:20]
        cash = run_model(replace(inp, ltv=0.0), cfg)
        alt_buyer = "sociedad" if inp.buyer != "sociedad" else "persona_fisica"
        alt = run_model(replace(inp, buyer=alt_buyer,
                                amortization_rate=tx["corporate_amortization"] if alt_buyer == "sociedad" else tx["irpf_building_amortization"]), cfg)
        a["comparison"] = {
            "contado": {k: cash["indicators"][k] for k in ("net_yield_pre_tax", "net_yield_post_tax", "cash_flow_monthly_post_tax", "irr")}
            | {"equity": cash["equity"]},
            "financiado": {k: fin["indicators"][k] for k in ("net_yield_pre_tax", "net_yield_post_tax", "cash_flow_monthly_post_tax", "irr", "cash_on_cash", "dscr")}
            | {"equity": fin["equity"], "ltv": inp.ltv},
            alt_buyer: {k: alt["indicators"][k] for k in ("net_yield_post_tax", "cash_flow_monthly_post_tax", "irr")},
        }
        occupied = bool(occ.get("applies"))
        a["sensitivity"] = risk.sensitivity(inp, cfg, occupied=occupied)
        a["scenarios"] = risk.scenarios(rent.get("monthly") or {}, inp, cfg, reno, occ.get("scenarios") if occupied else None)
        rc = rent.get("comparables") or []
        a["montecarlo"] = risk.monte_carlo(inp, cfg, rc, iterations=ctx.get("mc_iterations"), occupied=occupied)
        if auc:
            target = params.target_yield or 0.05
            from .finance import max_price_for_yield
            mp = max_price_for_yield(replace(inp, ltv=0.0), cfg, target)
            auc["max_justified_price"] = mp - auc["charges_reserve"] if mp else None
            auc["max_justified_basis"] = f"precio que da una rentabilidad neta del {target:.1%} con los supuestos actuales"
        a["fin_inputs"] = fin["inputs"]
    a["financials"] = fin
    a["model_notes"] = model_notes
    # --------------------------------------------------- ineficiencias
    hist = ctx["db"].price_history([l.uid for l in group]) if ctx.get("db") is not None else []
    a["price_history"] = hist
    a["events"] = ctx["db"].events([l.uid for l in group]) if ctx.get("db") is not None else []
    a["inefficiency"] = inefficiency.detect(
        {"first_seen": a["first_seen"], "published_at": subj.published_at, "prices": merged["prices"],
         "n_photos": max([len(l.photos) for l in group] + [l.raw.get("numPhotos") or 0 for l in group]),
         "description_len": len(subj.description or ""), "flags": subj.flags, "rooms": subj.rooms,
         "operation": subj.operation},
        value, rent, reno, special_costs, special_months, hist, muni or {}, cfg, acq_price,
        cfg["financing"]["discount_rate"])
    # --------------------------------------------------- riesgos y presupuesto
    risks = [v["label"] + (f" [{v['status']}]" if v.get("status") else "") for k, v in subj.flags.items()
             if k not in ("subasta",)]
    if scope["inside"] is None:
        risks.append("Ubicación no verificada respecto al ámbito de búsqueda")
    if rent.get("confidence") in ("insuficiente", "baja"):
        risks.append(f"Alquiler con confianza {rent.get('confidence')}")
    a["risks"] = risks
    budget = []
    if fin:
        if params.total_budget and fin["total_investment"] > params.total_budget:
            budget.append(f"La inversión total ({fin['total_investment']:,.0f} €) supera el presupuesto ({params.total_budget:,.0f} €)")
        if params.equity is not None and fin["equity"] > params.equity:
            budget.append(f"Requiere {fin['equity']:,.0f} € de capital propio (disponible {params.equity:,.0f} €)")
        if params.target_yield and fin["indicators"]["net_yield_pre_tax"] is not None and fin["indicators"]["net_yield_pre_tax"] < params.target_yield:
            budget.append("Rentabilidad neta estimada inferior a la objetivo")
    a["budget_notes"] = budget
    conf = [rent.get("confidence") or "insuficiente", value.get("confidence") or "insuficiente"]
    order = ["alta", "media", "baja", "insuficiente"]
    a["confidence"] = max(conf, key=order.index)
    a["score"] = scoring.score(a, cfg)
    return a


def table_row(a: dict) -> dict:
    """Fila de la tabla principal (sección 15)."""
    fin = a.get("financials") or {}
    ind = fin.get("indicators") or {}
    ineff = a.get("inefficiency") or {}
    return {
        "property_id": a["property_id"],
        "Inmueble": (a.get("title") or "")[:90],
        "Tipo": a.get("property_type"),
        "Operación": a.get("operation"),
        "Municipio": a.get("municipality"),
        "Precio anunciado": a.get("price"),
        "Precio entrada (subasta)": a.get("entry_price") if a.get("operation") == "subasta" else None,
        "Precio m²": a.get("price_m2"),
        "Superficie": a.get("surface"),
        "Habitaciones": a.get("rooms"),
        "Valor mercado estimado": (a.get("value") or {}).get("value"),
        "Descuento estimado": ineff.get("apparent_discount"),
        "Descuento ajustado": ineff.get("adjusted_discount"),
        "Coste reforma": (a.get("renovation") or {}).get("cost"),
        "Inversión total": fin.get("total_investment"),
        "Alquiler mensual estimado": ((a.get("rent") or {}).get("monthly") or {}).get("central"),
        "Rentabilidad bruta": ind.get("gross_yield_price"),
        "Rentabilidad neta": ind.get("net_yield_pre_tax"),
        "Rentabilidad neta desp. impuestos": ind.get("net_yield_post_tax"),
        "Cash flow mensual": ind.get("cash_flow_monthly_post_tax"),
        "TIR": ind.get("irr"),
        "Ocupación": (a.get("occupation") or {}).get("situation"),
        "Riesgos identificados": "; ".join(a.get("risks") or []),
        "Nivel de confianza": a.get("confidence"),
        "Puntuación": (a.get("score") or {}).get("total"),
        "Estado puntuación": (a.get("score") or {}).get("status"),
        "Ámbito": {True: "dentro", None: "no verificado", False: "fuera"}[(a.get("scope") or {}).get("inside")],
        "Distancia km": (a.get("scope") or {}).get("distance_km"),
        "Estado anuncio": a.get("listing_status"),
        "Fuentes": ", ".join(a.get("sources") or []),
        "Enlace original": (a.get("links") or [("", "")])[0][1] if a.get("links") else "",
        "lat": a.get("lat"), "lon": a.get("lon"),
    }
