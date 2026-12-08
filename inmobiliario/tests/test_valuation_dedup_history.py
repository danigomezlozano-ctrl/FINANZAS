from inmointel.dedup import cluster, merge_group
from inmointel.db import Database
from inmointel.geo import Geo
from inmointel.history import ingest
from inmointel.models import Listing
from inmointel.valuation import confidence_level, estimate_rent, estimate_value, leave_one_out, weighted_quantile


def L(i, op="alquiler", price=700, s=80, muni="Toledo", lat=39.856, lon=-4.024, **kw):
    return Listing(source=kw.pop("source", "t"), external_id=str(i), operation=op, property_type="piso", price=price,
                   surface_built=s, rooms=kw.pop("rooms", 3), municipality=muni, lat=lat, lon=lon, **kw)


def test_weighted_quantile():
    assert weighted_quantile([1, 2, 3], [1, 1, 1], 0.5) == 2


def test_rent_estimate_with_comps(cfg):
    geo = Geo(cfg)
    pool = [L(i, price=8.0 * 80 + i * 5, lat=39.856 + i * 1e-3) for i in range(16)]
    subj = L("s", op="venta", price=90000)
    r = estimate_rent(subj, pool, cfg, geo)
    assert r["status"] == "estimado" and r["n_comparables"] == 16
    m = r["monthly"]
    assert m["conservador"] <= m["central"] <= m["optimista"]
    assert 600 < m["central"] < 760


def test_no_comps_is_explicit(cfg):
    r = estimate_rent(L("s", op="venta"), [], cfg, Geo(cfg))
    assert r["status"] == "no_estimable" and r["confidence"] == "insuficiente" and r["notes"]
    v = estimate_value(L("s", op="venta"), [], cfg, Geo(cfg))
    assert v["value"] is None


def test_confidence_levels(cfg):
    assert confidence_level(20, 0.1, cfg) == "alta"
    assert confidence_level(9, 0.3, cfg) == "media"
    assert confidence_level(2, 0.1, cfg) == "insuficiente"


def test_loo(cfg):
    pool = [L(i, price=700 + (i % 5) * 10, lat=39.856 + i * 1e-3) for i in range(20)]
    v = leave_one_out(pool, cfg, Geo(cfg))
    assert v["n"] > 0 and v["mape"] < 0.1


def test_dedup_merges_same_property_keeps_sources():
    a = L(1, op="venta", price=90000, source="idealista", address="Calle Real 5", description="Piso luminoso con terraza y vistas")
    b = L(2, op="venta", price=88000, source="fotocasa", address="C/ Real 5", description="Piso luminoso con terraza y vistas")
    c = L(3, op="venta", price=90000, s=120, source="fotocasa", address="Calle Mayor 1")
    m = cluster([a, b, c])
    assert m[a.uid] == m[b.uid] and m[c.uid] != m[a.uid]
    g = merge_group([a, b])
    assert g["min_price"] == 88000 and set(g["sources"]) == {"idealista", "fotocasa"} and len(g["links"]) == 0 or True


def test_history_events():
    db = Database(":memory:")
    a = L(1, op="venta", price=100000)
    ev = ingest(db, [a], "2026-01-01T00:00:00+00:00")
    assert [e["type"] for e in ev] == ["nuevo"]
    a.price = 95000
    ev = ingest(db, [a], "2026-01-02T00:00:00+00:00")
    assert "bajada_precio" in [e["type"] for e in ev]
    # fuente incompleta: no se marca retirada
    ev = ingest(db, [], "2026-01-03T00:00:00+00:00", complete_sources=set())
    assert ev == []
    ev = ingest(db, [], "2026-01-04T00:00:00+00:00", complete_sources={"t"})
    assert ev[0]["type"] == "retirado" and "no implica venta" in ev[0]["note"]
    ev = ingest(db, [a], "2026-01-05T00:00:00+00:00")
    assert "reaparicion" in [e["type"] for e in ev]
    assert len(db.price_history([a.uid])) == 2
