from pathlib import Path

from conftest import FIXTURES, write_synthetic_csv
from inmointel.analysis import table_row
from inmointel.export import backup, export_excel
from inmointel.models import SearchParams
from inmointel.pipeline import Engine
from inmointel.scoring import score


def _engine(cfg, tmp_path):
    imp = Path(cfg["general"]["import_dir"])
    write_synthetic_csv(imp / "test_anuncios.csv")
    (imp / "boe").mkdir(parents=True)
    for f in FIXTURES.glob("boe_*.html"):
        (imp / "boe" / f.name).write_bytes(f.read_bytes())
    e = Engine(cfg)
    e.update(references=False, enrich_catastro=False, geocode=False)
    return e


def test_end_to_end_no_exclusion_by_circumstances(cfg, tmp_path):
    e = _engine(cfg, tmp_path)
    res = e.search(SearchParams(max_price=10**7), mc_iterations=50)
    an = res["analyses"]
    occupied = [a for a in an if "ocupado" in (a.get("flags") or {})]
    assert occupied, "los inmuebles ocupados deben seguir visibles"
    assert any(a["operation"] == "subasta" for a in an)
    assert any((a.get("score") or {}).get("total") is None for a in an), "puntuación no calculable visible"
    occ = occupied[0]
    assert occ["occupation"]["applies"] and occ["financials"]["start_month"] > 6
    cov = res["coverage"]
    for k in ("fuentes_con_datos", "inmuebles_unicos", "duplicados_detectados", "datos_incompletos",
              "errores_adquisicion", "fecha_actualizacion_fuentes", "advertencia"):
        assert k in cov
    assert "No se ha rastreado la totalidad" in cov["advertencia"]
    row = table_row(an[0])
    for k in ("Inmueble", "Municipio", "Precio anunciado", "Precio m²", "Valor mercado estimado", "Descuento estimado",
              "Coste reforma", "Inversión total", "Alquiler mensual estimado", "Rentabilidad bruta", "Rentabilidad neta",
              "Cash flow mensual", "Ocupación", "Riesgos identificados", "Nivel de confianza", "Puntuación", "Enlace original"):
        assert k in row
    xls = export_excel(an, tmp_path / "out.xlsx", cov)
    assert xls.exists() and xls.stat().st_size > 5000
    assert backup(cfg) is not None


def test_price_and_scope_are_the_only_hard_filters(cfg, tmp_path):
    e = _engine(cfg, tmp_path)
    low = e.search(SearchParams(max_price=60000), mc_iterations=10)
    for a in low["analyses"]:
        ep = a.get("entry_price")
        assert ep is None or ep <= 60000
    assert low["coverage"]["excluidos_por_parametros_obligatorios"]["precio"] > 0
    bargas = e.search(SearchParams(max_price=10**7, municipalities=["Bargas"]), mc_iterations=10)
    assert all(a["scope"]["inside"] in (True, None) for a in bargas["analyses"])
    assert {a["municipality"] for a in bargas["analyses"] if a["scope"]["inside"]} == {"Bargas"}


def test_scoring_weights_and_provisional(cfg):
    a = {"financials": {"indicators": {"net_yield_pre_tax": 0.06, "cash_flow_monthly_post_tax": 100},
                        "total_investment": 100000}, "flags": {}, "rent": {"confidence": "alta"}}
    s = score(a, cfg)
    assert s["status"].startswith("provisional") and 0 <= s["total"] <= 100
    cfg["scoring"]["weights"] = {k: (1.0 if k == "rentabilidad_neta" else 0.0) for k in cfg["scoring"]["weights"]}
    assert score(a, cfg)["total"] == 75.0
    assert score({"flags": {}}, cfg)["status"] == "no calculable"


def test_api(cfg, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    import inmointel.api as api
    api._engine = _engine(cfg, tmp_path)
    c = TestClient(api.app)
    assert c.get("/health").json()["ok"]
    r = c.post("/search", json={"max_price": 100000}).json()
    assert r["n"] >= 1 and "coverage" in r
    pid = r["results"][0]["property_id"]
    d = c.get(f"/runs/{r['run_id']}/properties/{pid}").json()
    assert d["property_id"] == pid
    assert len(c.get("/sources").json()) > 20
