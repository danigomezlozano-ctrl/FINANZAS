from inmointel.models import Listing
from inmointel.normalize import (detect_condition, detect_flags, detect_type, normalize_listing, ownership_share,
                                 parse_bool, parse_number, validate_listing)


def test_parse_number_spanish_formats():
    assert parse_number("216.000,00 €") == 216000.0
    assert parse_number("4.320,00 €") == 4320.0
    assert parse_number("1,5") == 1.5
    assert parse_number("95 m²") == 95
    assert parse_number("1.200") == 1200
    assert parse_number(None) is None
    assert parse_number("sin dato") is None


def test_parse_bool():
    assert parse_bool("Sí") is True and parse_bool("no") is False and parse_bool("") is None


def test_detect_type_first_mention():
    assert detect_type("VIVIENDA con plaza de garaje") == "piso"
    assert detect_type("DOS PLAZAS DE APARCAMIENTO") == "garaje"
    assert detect_type("VIVIENDA UNIFAMILAR PAREADA") == "chalet"
    assert detect_type("NAVE INDUSTRIAL") == "nave"


def test_flags_and_negations():
    f = detect_flags("Chalet ocupado con cargas, nuda propiedad, sin ascensor")
    assert {"ocupado", "cargas", "nuda_propiedad", "sin_ascensor"} <= set(f)
    assert all(v["status"] == "inferido" for v in f.values())
    assert "cargas" not in detect_flags("Libre de cargas y no ocupado")
    assert "ocupado" not in detect_flags("Libre de cargas y no ocupado")


def test_condition_and_share():
    assert detect_condition("necesita reforma integral") == "a_reformar"
    assert detect_condition("listo para entrar a vivir") == "buen_estado"
    assert ownership_share("50 % PLENO DOMINIO SOLAR") == 0.5
    assert abs(ownership_share("19,8482764% PLENO DOMINIO. VIVIENDA") - 0.198482764) < 1e-9


def test_normalize_never_drops_and_validates():
    l = Listing(source="x", external_id="1", description="Piso ocupado a reformar", price=-5, municipality="toledo")
    normalize_listing(l)
    assert l.price is None and "ocupado" in l.flags and l.condition == "a_reformar"
    assert "precio desconocido" in validate_listing(l)
