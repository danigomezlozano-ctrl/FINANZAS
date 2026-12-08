from conftest import FIXTURES
from inmointel.sources.boe_open_data import judicial_items, parse_edict
from inmointel.sources.boe_subastas import build_listings, parse_detail_page, parse_results_page, search_url


def _load():
    r = parse_results_page((FIXTURES / "boe_resultados_toledo.html").read_text(encoding="utf-8", errors="replace"))
    d = [parse_detail_page((FIXTURES / f).read_text(encoding="utf-8", errors="replace"))
         for f in ("boe_detalle_general.html", "boe_detalle_bienes.html")]
    return r, d


def test_results_page_real_fixture():
    r, _ = _load()
    assert len(r) == 14
    assert r[0]["id"].startswith("SUB-")
    assert any(x["lotes"] == 2 for x in r)


def test_detail_and_lots_are_not_lost():
    r, d = _load()
    assert d[0]["general"]["Tipo de subasta"] == "JUDICIAL EN VÍA DE APREMIO"
    ls = build_listings(r, d, "2026-12-08")
    ids = {l.external_id for l in ls}
    assert "SUB-JA-2026-269567-L1" in ids and "SUB-JA-2026-269567-L2" in ids
    l1 = next(l for l in ls if l.external_id == "SUB-JA-2026-269567-L1")
    assert l1.auction["valor_subasta"] == 216000.0
    assert l1.auction["deposito"] == 10800.0
    assert l1.auction["origen"].startswith("Judicial")
    assert l1.municipality == "Madrid"
    assert all(l.operation == "subasta" for l in ls)
    share = [l for l in ls if l.auction.get("ownership_share")]
    assert share, "las participaciones indivisas deben detectarse"


def test_search_url():
    u = search_url("45")
    assert "subastas.boe.es" in u and "dato%5B8%5D=45" in u


def test_open_data_parsers():
    sumario = {"data": {"sumario": {"diario": [{"seccion": [{"codigo": "4", "nombre": "IV. Administración de Justicia",
               "departamento": [{"nombre": "TRIBUNALES", "epigrafe": [{"nombre": "x", "item": [
                   {"identificador": "BOE-B-2026-1", "titulo": "TOLEDO", "url_html": "https://www.boe.es/x"}]}]}]}]}]}}}
    items = judicial_items(sumario)
    assert items[0]["court_town"] == "TOLEDO"
    p = parse_edict("Anuncio de subasta judicial ... https://subastas.boe.es/ds.php?id=SUB-JA-2026-269567 Madrid")
    assert p["sub_id"] == "SUB-JA-2026-269567" and p["is_auction"]
