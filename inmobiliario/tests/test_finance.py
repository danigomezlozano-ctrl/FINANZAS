import pytest

from inmointel.finance import (FinInputs, acquisition_costs, annuity_payment, irr, max_price_for_yield, run_model,
                               savings_tax, simulate)


def test_annuity():
    assert annuity_payment(70000, 0.03, 25) == pytest.approx(331.95, abs=0.01)
    assert annuity_payment(12000, 0.0, 1) == pytest.approx(1000)


def test_itp_clm_and_new_build(cfg):
    a = acquisition_costs(FinInputs(price=100000, rent_monthly=600), cfg)
    assert a["items"]["ITP"] == pytest.approx(9000)
    b = acquisition_costs(FinInputs(price=100000, rent_monthly=600, new_build=True), cfg)
    assert b["items"]["IVA"] == pytest.approx(10000) and b["items"]["AJD"] == pytest.approx(1500)
    c = acquisition_costs(FinInputs(price=100000, rent_monthly=600, province="Madrid"), cfg)
    assert c["items"]["ITP"] == pytest.approx(6000)


def test_principal_is_not_an_expense(cfg):
    inp = FinInputs(price=100000, rent_monthly=700, ltv=0.7, term_years=25)
    sim = simulate(inp, cfg)
    y = sim["years"]
    assert sum(r["principal"] for r in y) + y[-1]["loan_balance"] == pytest.approx(70000, abs=1)
    for r in y:   # NOI no incluye deuda; CF = NOI - (intereses + principal)
        assert r["cf_pre_tax"] == pytest.approx(r["noi"] - r["interest"] - r["principal"])


def test_cash_vs_financed_and_indicators(cfg):
    cash = run_model(FinInputs(price=100000, rent_monthly=700), cfg)
    fin = run_model(FinInputs(price=100000, rent_monthly=700, ltv=0.7), cfg)
    assert cash["indicators"]["dscr"] is None and fin["indicators"]["dscr"] > 1
    assert cash["indicators"]["net_yield_pre_tax"] == pytest.approx(fin["indicators"]["net_yield_pre_tax"], rel=0.02)
    assert fin["equity"] < cash["equity"]
    assert set(fin["projections"]) == {1, 5, 10, 20}
    assert 0 < fin["indicators"]["break_even_occupancy"] < 1


def test_min_rent_gives_zero_cashflow(cfg):
    base = FinInputs(price=100000, rent_monthly=700, ltv=0.7, community_monthly=50, ibi_annual=300, months_before_rent=0)
    r = run_model(base, cfg)
    from dataclasses import replace
    r2 = run_model(replace(base, rent_monthly=r["indicators"]["min_rent_monthly"]), cfg)
    assert abs(r2["indicators"]["cash_flow_annual_pre_tax"]) < 120  # efecto de la inflación de costes en el año 2


def test_max_price_for_yield(cfg):
    inp = FinInputs(price=100000, rent_monthly=700)
    p = max_price_for_yield(inp, cfg, 0.05)
    from dataclasses import replace
    r = run_model(replace(inp, price=p), cfg)
    assert r["indicators"]["net_yield_pre_tax"] == pytest.approx(0.05, abs=0.001)


def test_irr_and_tax_helpers(cfg):
    assert irr([-100, 110]) == pytest.approx(0.10)
    assert irr([100, 100]) is None
    assert savings_tax(10000, cfg["taxes"]["savings_tax_brackets"]) == pytest.approx(6000 * 0.19 + 4000 * 0.21)


def test_company_vs_individual(cfg):
    pf = run_model(FinInputs(price=100000, rent_monthly=800), cfg)
    sl = run_model(FinInputs(price=100000, rent_monthly=800, buyer="sociedad"), cfg)
    assert pf["indicators"]["net_yield_post_tax"] != sl["indicators"]["net_yield_post_tax"]


def test_occupied_delays_income(cfg):
    free = run_model(FinInputs(price=60000, rent_monthly=500), cfg)
    occ = run_model(FinInputs(price=60000, rent_monthly=500, special_months=14, special_costs=4000), cfg)
    assert occ["start_month"] > free["start_month"]
    assert occ["years"][0]["rent"] == 0
    assert (occ["indicators"]["irr"] or -1) < (free["indicators"]["irr"] or 0)
