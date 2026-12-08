"""Modelo financiero individual por inmueble.

Simulación mensual (hasta 20 años) agregada por años, para:
- inversión inicial completa (impuestos, notaría, registro, gestoría,
  tasación, reforma, mobiliario, costes jurídicos y de posesión, periodo sin
  ingresos, contingencias);
- explotación (rentas, desocupación, impagos, gastos);
- deuda (cuota francesa separando intereses y amortización del principal: el
  principal NO es gasto, aumenta el patrimonio; no se cuenta dos veces);
- impuestos (IRPF persona física o Impuesto sobre Sociedades);
- venta al final del horizonte (costes, plusvalía municipal, ganancia patrimonial).

Todos los parámetros proceden de config/default.yaml o de la búsqueda; el
resultado incluye la lista de supuestos utilizados.
"""
from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field

import numpy as np
from scipy.optimize import brentq

HORIZON_MAX = 20


@dataclass
class FinInputs:
    price: float
    rent_monthly: float
    surface: float | None = None
    province: str = "Toledo"
    property_type: str = "piso"
    new_build: bool = False
    renovation_cost: float = 0.0
    renovation_months: float = 0.0
    furniture: float = 0.0
    special_costs: float = 0.0          # jurídicos/posesión/cargas/reservas
    special_months: float = 0.0         # meses sin posesión
    extra_monthly_carry: float = 0.0    # p.ej. suministros durante obras
    community_monthly: float = 0.0
    ibi_annual: float = 0.0
    insurance_annual: float = 250.0
    maintenance_pct: float = 0.05
    management_pct: float = 0.0
    default_pct: float = 0.04
    vacancy_months: float = 0.75
    extraordinary_pct: float = 0.02
    ltv: float = 0.0
    interest_rate: float = 0.03
    term_years: int = 25
    buyer: str = "persona_fisica"
    marginal_rate: float = 0.30
    rent_reduction: float = 0.50
    corporate_rate: float = 0.25
    construction_share: float = 0.60
    amortization_rate: float = 0.03
    horizon: int = 10
    appreciation: float = 0.015
    rent_growth: float = 0.02
    cost_inflation: float = 0.02
    discount_rate: float = 0.06
    selling_costs_pct: float = 0.04
    plusvalia_pct_gain: float = 0.03
    market_value: float | None = None   # valor de mercado tras reforma (base de revalorización)
    months_before_rent: float = 2.0
    with_appraisal: bool | None = None


def itp_rate(cfg: dict, province: str) -> tuple[float, str]:
    t = cfg["taxes"]["itp_by_province"].get(province)
    if t:
        return t["rate"], f"ITP {t['rate']:.0%} {t['region']} ({t['source']}; revisado {t['checked']})"
    return cfg["taxes"]["itp_default_rate"], f"ITP {cfg['taxes']['itp_default_rate']:.0%} (supuesto: provincia {province or '?'} sin configurar)"


def acquisition_costs(inp: FinInputs, cfg: dict) -> dict:
    ac, tx = cfg["acquisition_costs"], cfg["taxes"]
    p = inp.price
    items: dict[str, float] = {}
    notes = []
    commercial = inp.property_type in ("local", "nave", "garaje", "solar", "trastero")
    if inp.new_build:
        iva = tx["iva_commercial"] if commercial else tx["iva_new_housing"]
        ajd = tx["ajd_by_province"].get(inp.province, tx["ajd_default_rate"])
        items["IVA"] = p * iva
        items["AJD"] = p * ajd
        notes.append(f"Obra nueva: IVA {iva:.0%} + AJD {ajd:.2%}")
    else:
        rate, note = itp_rate(cfg, inp.province)
        items["ITP"] = p * rate
        notes.append(note)
    items["Notaría"] = ac["notary_base"] + p * ac["notary_pct"]
    items["Registro"] = ac["registry_base"] + p * ac["registry_pct"]
    items["Gestoría"] = ac["gestoria"]
    loan = p * inp.ltv
    if loan > 0:
        items["Tasación"] = ac["appraisal"]
        items["Costes hipoteca"] = ac["mortgage_other_costs"] + loan * ac["mortgage_opening_fee_pct"]
    items["Revisión jurídica"] = ac["legal_due_diligence"]
    items["Reforma"] = inp.renovation_cost
    items["Mobiliario"] = inp.furniture
    items["Costes especiales (posesión, cargas, jurídicos)"] = inp.special_costs
    items["Fondo de contingencias"] = p * ac["contingency_pct"]
    items = {k: round(v, 2) for k, v in items.items() if v}
    total_costs = sum(items.values())
    return {"items": items, "total_costs": total_costs, "loan": loan, "notes": notes}


def annuity_payment(principal: float, annual_rate: float, years: int) -> float:
    if principal <= 0:
        return 0.0
    n = years * 12
    r = annual_rate / 12
    if r == 0:
        return principal / n
    return principal * r / (1 - (1 + r) ** -n)


def savings_tax(gain: float, brackets: list) -> float:
    if gain <= 0:
        return 0.0
    tax, prev = 0.0, 0.0
    for limit, rate in brackets:
        limit = float(limit)
        portion = min(gain, limit) - prev
        if portion > 0:
            tax += portion * rate
        prev = limit
        if gain <= limit:
            break
    return tax


def irr(cashflows: list[float]) -> float | None:
    cf = np.asarray(cashflows, dtype=float)
    if not (cf < 0).any() or not (cf > 0).any():
        return None

    def npv(r):
        return float(np.sum(cf / (1 + r) ** np.arange(len(cf))))
    try:
        lo, hi = -0.99, 10.0
        if npv(lo) * npv(hi) > 0:
            return None
        return brentq(npv, lo, hi, maxiter=200)
    except Exception:
        return None


def npv(rate: float, cashflows: list[float]) -> float:
    return float(sum(c / (1 + rate) ** i for i, c in enumerate(cashflows)))


def simulate(inp: FinInputs, cfg: dict) -> dict:
    acq = acquisition_costs(inp, cfg)
    total_investment = inp.price + acq["total_costs"]
    loan = acq["loan"]
    equity = total_investment - loan
    pay = annuity_payment(loan, inp.interest_rate, inp.term_years)
    start_month = math.ceil(max(inp.special_months, 0) + max(inp.renovation_months, 0) + inp.months_before_rent)
    months = HORIZON_MAX * 12
    vac = min(max(inp.vacancy_months / 12.0, 0), 1)
    var_pct = inp.maintenance_pct + inp.management_pct + inp.default_pct + inp.extraordinary_pct
    balance = loan
    r_m = inp.interest_rate / 12
    years = []
    tx = cfg["taxes"]
    amort_base = (inp.price + acq["total_costs"] - inp.furniture - acq["items"].get("Fondo de contingencias", 0)) * inp.construction_share
    annual_amort = amort_base * inp.amortization_rate + inp.furniture * 0.10
    carry_fwd: list[float] = []      # exceso de intereses+conservación (IRPF), 4 años
    loss_fwd = 0.0                   # bases negativas (IS)
    for y in range(HORIZON_MAX):
        g_rent = (1 + inp.rent_growth) ** y
        g_cost = (1 + inp.cost_inflation) ** y
        rent_y = interest_y = principal_y = 0.0
        months_rented = 0
        for m in range(12):
            month = y * 12 + m
            if month >= start_month:
                rent_y += inp.rent_monthly * g_rent * (1 - vac)
                months_rented += 1
            if balance > 0 and month < inp.term_years * 12:
                it = balance * r_m
                pr = min(pay - it, balance)
                interest_y += it
                principal_y += pr
                balance -= pr
        potential = inp.rent_monthly * g_rent * months_rented
        variable = rent_y * var_pct
        fixed = (inp.community_monthly * 12 + inp.ibi_annual + inp.insurance_annual) * g_cost
        carry = inp.extra_monthly_carry * min(12, max(0, start_month - y * 12)) if start_month > y * 12 else 0.0
        opex = variable + fixed + carry
        noi = rent_y - opex
        debt_service = interest_y + principal_y
        cf_pre = noi - debt_service
        # ---- impuestos
        maint_y = rent_y * inp.maintenance_pct
        if inp.buyer == "sociedad":
            taxable = noi - interest_y - annual_amort
            use = min(loss_fwd, max(taxable, 0))
            taxable_after = taxable - use
            loss_fwd = loss_fwd - use + (-taxable if taxable < 0 else 0)
            tax = max(taxable_after, 0) * inp.corporate_rate
            tax_unlev = max(noi - annual_amort, 0) * inp.corporate_rate
        else:
            # Intereses + conservación limitados a los ingresos (art. 23 LIRPF), exceso 4 años
            capped_items = interest_y + maint_y
            avail = rent_y
            use_prev = 0.0
            new_cf = []
            for amt, age in carry_fwd:
                room = max(avail - capped_items - use_prev, 0)
                u = min(room, amt)
                use_prev += u
                if amt - u > 0 and age < 4:
                    new_cf.append((amt - u, age + 1))
            deductible_capped = min(capped_items + use_prev, avail)
            excess = max(capped_items - avail, 0)
            if excess > 0:
                new_cf.append((excess, 1))
            carry_fwd = new_cf
            other = opex - maint_y
            net = rent_y - deductible_capped - other - annual_amort
            taxable = net * (1 - inp.rent_reduction) if net > 0 else net
            tax = max(taxable, 0) * inp.marginal_rate
            net_u = rent_y - min(maint_y, rent_y) - other - annual_amort
            tax_unlev = max(net_u * (1 - inp.rent_reduction), 0) * inp.marginal_rate
        cf_post = cf_pre - tax
        value_base = inp.market_value or inp.price
        value = value_base * (1 + inp.appreciation) ** (y + 1)
        years.append({"year": y + 1, "potential_rent": potential, "rent": rent_y, "opex": opex, "noi": noi,
                      "interest": interest_y, "principal": principal_y, "debt_service": debt_service,
                      "cf_pre_tax": cf_pre, "tax": tax, "tax_unlevered": tax_unlev, "cf_post_tax": cf_post,
                      "loan_balance": max(balance, 0), "value": value, "equity_position": value - max(balance, 0),
                      "amortization_fiscal": annual_amort})
    return {"acq": acq, "total_investment": total_investment, "equity": equity, "loan": loan, "payment": pay,
            "start_month": start_month, "years": years, "var_pct": var_pct, "amort_base": amort_base}


def sale_at(sim: dict, inp: FinInputs, cfg: dict, h: int) -> dict:
    y = sim["years"][h - 1]
    value = y["value"]
    selling = value * inp.selling_costs_pct
    acq_cost = inp.price + sim["acq"]["total_costs"] - sim["acq"]["items"].get("Fondo de contingencias", 0) - inp.furniture
    accumulated_amort = sum(yy["amortization_fiscal"] for yy in sim["years"][:h]) - inp.furniture * 0.10 * h
    gain = value - selling - (acq_cost - accumulated_amort)
    plusvalia = max(gain, 0) * inp.plusvalia_pct_gain
    if inp.buyer == "sociedad":
        cgt = max(gain - plusvalia, 0) * inp.corporate_rate
    else:
        cgt = savings_tax(gain - plusvalia, cfg["taxes"]["savings_tax_brackets"])
    net = value - selling - plusvalia - cgt - y["loan_balance"]
    return {"value": value, "selling_costs": selling, "gain": gain, "plusvalia_municipal": plusvalia,
            "capital_gains_tax": cgt, "loan_repayment": y["loan_balance"], "net_proceeds": net}


def run_model(inp: FinInputs, cfg: dict, target_yield: float | None = None) -> dict:
    sim = simulate(inp, cfg)
    years = sim["years"]
    # año estabilizado: primer año completo con renta
    stab_idx = min(sim["start_month"] // 12 + (1 if sim["start_month"] % 12 else 0), HORIZON_MAX - 1)
    st = years[stab_idx]
    ti, eq = sim["total_investment"], sim["equity"]
    annual_rent_potential = inp.rent_monthly * 12
    fixed = inp.community_monthly * 12 + inp.ibi_annual + inp.insurance_annual
    ds = st["debt_service"]
    gross_eff = st["potential_rent"] or annual_rent_potential
    h = max(1, min(int(inp.horizon), HORIZON_MAX))
    sale = sale_at(sim, inp, cfg, h)
    flows = [-eq] + [y["cf_post_tax"] for y in years[:h]]
    flows[-1] += sale["net_proceeds"]
    irr_v = irr(flows)
    npv_v = npv(inp.discount_rate, flows)
    cum = -eq
    payback = None
    for y in years:
        cum += y["cf_post_tax"]
        if cum >= 0 and payback is None:
            payback = y["year"]
    denom = gross_eff * (1 - inp.vacancy_months / 12) * (1 - sim["var_pct"]) if gross_eff else 0
    min_rent = (fixed + ds) / ((1 - inp.vacancy_months / 12) * (1 - sim["var_pct"])) / 12 if (1 - sim["var_pct"]) > 0 else None
    be_occ = (fixed + ds) / (annual_rent_potential * (1 - sim["var_pct"])) if annual_rent_potential else None
    ind = {
        "gross_yield_price": annual_rent_potential / inp.price if inp.price else None,
        "gross_yield_investment": annual_rent_potential / ti if ti else None,
        "net_yield_pre_tax": st["noi"] / ti if ti else None,
        "net_yield_post_tax": (st["noi"] - st["tax_unlevered"]) / ti if ti else None,
        "cash_flow_monthly_pre_tax": st["cf_pre_tax"] / 12,
        "cash_flow_monthly_post_tax": st["cf_post_tax"] / 12,
        "cash_flow_annual_pre_tax": st["cf_pre_tax"],
        "cash_flow_annual_post_tax": st["cf_post_tax"],
        "cash_on_cash": st["cf_pre_tax"] / eq if eq > 0 else None,
        "roic": (st["noi"] - st["tax_unlevered"]) / ti if ti else None,
        "irr": irr_v, "npv": npv_v,
        "dscr": st["noi"] / ds if ds > 0 else None,
        "payback_years": payback,
        "break_even_occupancy": be_occ,
        "min_rent_monthly": min_rent,
        "noi_stabilized": st["noi"],
        "stabilized_year": st["year"],
    }
    if target_yield:
        ind["max_price_for_target"] = max_price_for_yield(inp, cfg, target_yield)
    proj = {}
    for hh in (1, 5, 10, 20):
        s = sale_at(sim, inp, cfg, hh)
        cum_cf = sum(y["cf_post_tax"] for y in years[:hh])
        total = cum_cf + s["net_proceeds"] - eq
        proj[hh] = {"cum_cash_flow_post_tax": cum_cf, "value": s["value"], "loan_balance": years[hh - 1]["loan_balance"],
                    "net_worth": years[hh - 1]["equity_position"], "principal_repaid": sim["loan"] - years[hh - 1]["loan_balance"],
                    "net_sale_proceeds": s["net_proceeds"], "total_return": total,
                    "total_return_pct": total / eq if eq > 0 else None,
                    "irr_if_sold": irr([-eq] + [y["cf_post_tax"] for y in years[:hh - 1]] + [years[hh - 1]["cf_post_tax"] + s["net_proceeds"]])}
    return {"inputs": asdict(inp), "acquisition": sim["acq"], "total_investment": ti, "equity": eq, "loan": sim["loan"],
            "monthly_payment": sim["payment"], "start_month": sim["start_month"], "indicators": ind, "sale": sale,
            "projections": proj, "years": years}


def max_price_for_yield(inp: FinInputs, cfg: dict, target: float) -> float | None:
    """Precio máximo de compra para alcanzar una rentabilidad neta (antes de
    impuestos, sobre inversión total) objetivo, con el resto de supuestos fijos."""
    def f(p):
        x = FinInputs(**{**asdict(inp), "price": p, "ltv": 0.0})
        sim = simulate(x, cfg)
        stab = min(sim["start_month"] // 12 + (1 if sim["start_month"] % 12 else 0), HORIZON_MAX - 1)
        return sim["years"][stab]["noi"] / sim["total_investment"] - target
    try:
        lo, hi = 1000.0, max(inp.price * 5, 50000.0)
        if f(lo) < 0:
            return None
        if f(hi) > 0:
            return hi
        return brentq(f, lo, hi, xtol=50)
    except Exception:
        return None
