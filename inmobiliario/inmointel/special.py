"""Módulos de situaciones especiales: reforma, ocupación/posesión, subastas,
participaciones indivisas. Ninguna circunstancia excluye un inmueble: aquí
se cuantifica su efecto mediante escenarios explícitos.
"""
from __future__ import annotations

import re

from .models import ASSUMED, INFERRED, OBSERVED, Listing
from .normalize import strip_accents


def renovation_assessment(lst: Listing, cfg: dict, surface: float | None) -> dict:
    rc = cfg["renovation"]
    text = strip_accents(f"{lst.title} {lst.description}").lower()
    cond = lst.condition or "desconocido"
    status = lst.provenance.get("condition", INFERRED)
    if cond == "a_reformar":
        level = "integral" if re.search(r"integral|rehabilitar|ruina|derribo|completa", text) else "parcial"
        basis = "estado 'a reformar'" + (" (reforma integral mencionada)" if level == "integral" else "")
    elif cond in ("buen_estado", "a_estrenar"):
        level, basis = "ninguna", f"estado '{cond}'"
    else:
        no_visit = "sin_visita" in lst.flags or lst.operation == "subasta"
        old = lst.year_built is not None and lst.year_built < 1985
        level = "parcial" if (no_visit or old) else "ligera"
        status = ASSUMED
        basis = ("estado desconocido; " + ("no visitable/subasta" if no_visit else "antigüedad" if old else "prudencia") +
                 f" -> reforma {level} (supuesto)")
    lv = rc["levels"][level]
    out = {"level": level, "basis": basis, "status": status, "months": lv["months"], "eur_m2": lv["eur_m2"],
           "source_note": rc["source_note"]}
    if not surface:
        out.update({"cost": None, "scenarios": {}, "note": "superficie desconocida: coste no calculable"})
        return out
    base = lv["eur_m2"] * surface
    out["scenarios"] = {k: base * (1 + v) for k, v in rc["overrun_scenarios"].items()}
    out["cost"] = out["scenarios"]["central"]
    out["duration_scenarios"] = {"optimista": lv["months"], "central": lv["months"] * 1.25, "pesimista": lv["months"] * 1.75}
    out["value_uplift"] = rc["post_reform_value_uplift"].get(level, 0.0)
    return out


def occupation_assessment(lst: Listing, cfg: dict, surface: float | None) -> dict:
    oc = cfg["occupation"]
    flags = lst.flags
    occupied = "ocupado" in flags or "sin_posesion" in flags
    tenant = "con_inquilino" in flags
    if not occupied and not tenant:
        pos = lst.auction.get("situacion_posesoria") if lst.auction else None
        if lst.operation == "subasta" and (not pos or "no consta" in pos.lower()):
            return {"situation": "desconocida", "status": "desconocido",
                    "note": "Subasta sin información posesoria: se aplica el escenario de posesión incierta",
                    "scenarios": _occ_scenarios(oc, surface), "central": "via_judicial_central", "applies": True}
        return {"situation": "libre (según información disponible)", "status": INFERRED if lst.flags else "desconocido",
                "applies": False}
    if tenant and not occupied:
        return {"situation": "con arrendatario", "status": flags["con_inquilino"]["status"], "applies": False,
                "note": oc["with_tenant_note"] + " Se usa la renta estimada de mercado mientras no conste la renta real."}
    return {"situation": "ocupado / sin posesión", "status": (flags.get("ocupado") or flags.get("sin_posesion"))["status"],
            "scenarios": _occ_scenarios(oc, surface), "central": "via_judicial_central", "applies": True,
            "note": oc["note"]}


def _occ_scenarios(oc: dict, surface: float | None) -> dict:
    dmg = oc["damage_reserve_eur_m2"] * (surface or 80)
    return {k: {"months": v["months"], "cost": v["legal_cost"] + v.get("agreement_cost", 0) + dmg,
                "legal_cost": v["legal_cost"], "agreement_cost": v.get("agreement_cost", 0), "damage_reserve": dmg}
            for k, v in oc["scenarios"].items()}


def auction_assessment(lst: Listing, cfg: dict) -> dict:
    a = lst.auction or {}
    ac = cfg["auctions"]
    valor = a.get("valor_subasta")
    pmin = a.get("puja_minima")
    sid = a.get("id", "")
    judicial = sid.startswith("SUB-J")
    notes = []
    if pmin and not judicial:
        central, basis = pmin, "puja mínima/tipo de la subasta (precio de salida observado)"
    elif valor:
        pct = 0.70 if judicial else 1.0
        central = max(valor * pct, pmin or 0)
        basis = (f"{pct:.0%} del valor de subasta (supuesto: en subastas judiciales, posturas ≥70 % permiten la "
                 "aprobación directa del remate, art. 670 LEC)") if judicial else "valor de subasta"
    else:
        central, basis = None, "valor de subasta desconocido (guarde la ficha de detalle para obtenerlo)"
    deposit = a.get("deposito") or (valor * 0.05 if valor else None)
    share = a.get("ownership_share")
    if share is not None and share < 1:
        notes.append(f"Se subasta el {share:.2%} de la propiedad: la explotación en alquiler requiere acuerdo con los "
                     "demás copropietarios o una acción de división de la cosa común (plazo y coste inciertos).")
    if a.get("cargas"):
        notes.append(f"Cargas declaradas: {a['cargas'][:300]}")
    else:
        notes.append(f"Cargas no detalladas: se reserva un {ac['unknown_charges_reserve_pct']:.0%} del valor (supuesto). "
                     "Revise la certificación de cargas del expediente.")
    return {"origin": a.get("origen"), "valor_subasta": valor, "valor_tasacion": a.get("valor_tasacion"),
            "puja_minima": pmin, "sin_puja_minima": a.get("sin_puja_minima"), "deposito": deposit,
            "deposito_status": OBSERVED if a.get("deposito") else ASSUMED, "fecha_fin": a.get("fecha_fin"),
            "assumed_price": central, "price_basis": basis, "ownership_share": share,
            "vivienda_habitual": a.get("vivienda_habitual"), "situacion_posesoria": a.get("situacion_posesoria"),
            "visitable": a.get("visitable"), "cargas": a.get("cargas"), "notes": notes,
            "charges_reserve": (valor or central or 0) * ac["unknown_charges_reserve_pct"] if not a.get("cargas") else 0.0,
            "extra_legal_costs": ac["extra_legal_costs"]}
