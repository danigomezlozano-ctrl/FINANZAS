"""Normalización de anuncios y detección de circunstancias especiales.

Las circunstancias detectadas a partir del texto del anuncio se marcan como
"inferido" (deducido del texto) o "declarado" (campo explícito del anunciante
o de la fuente). Nunca se usan para excluir inmuebles.
"""
from __future__ import annotations

import re
import unicodedata

from .models import DECLARED, INFERRED, OBSERVED, Listing

# --------------------------------------------------------------------------
# Utilidades de parseo
# --------------------------------------------------------------------------

def strip_accents(s: str) -> str:
    return unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode()


def parse_number(s) -> float | None:
    """'216.000,00 €' -> 216000.0 ; '1,5' -> 1.5 ; '95 m²' -> 95."""
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return float(s)
    txt = str(s).strip()
    m = re.search(r"-?\d[\d.,\s]*", txt)
    if not m:
        return None
    num = m.group(0).replace(" ", "").strip(".,")
    if "," in num and "." in num:
        num = num.replace(".", "").replace(",", ".") if num.rfind(",") > num.rfind(".") else num.replace(",", "")
    elif "," in num:
        parts = num.split(",")
        num = num.replace(",", ".") if len(parts[-1]) != 3 or len(parts) == 2 and len(parts[-1]) < 3 else num.replace(",", "")
    elif "." in num:
        parts = num.split(".")
        if len(parts) > 2 or len(parts[-1]) == 3:
            num = num.replace(".", "")
    try:
        return float(num)
    except ValueError:
        return None


def parse_bool(v) -> bool | None:
    if v is None or v == "":
        return None
    if isinstance(v, bool):
        return v
    t = strip_accents(str(v)).strip().lower()
    if t in {"si", "s", "yes", "y", "true", "1", "x", "con"}:
        return True
    if t in {"no", "n", "false", "0", "sin"}:
        return False
    return None


TYPE_PATTERNS = [
    ("garaje", r"\b(plaza[s]? de (garaje|aparcamiento)|garaje|aparcamiento|parking)\b"),
    ("trastero", r"\btrastero\b"),
    ("local", r"\b(local( comercial)?|oficina)\b"),
    ("nave", r"\bnave\b"),
    ("solar", r"\b(solar|parcela|terreno|finca rustica|rustica)\b"),
    ("edificio", r"\bedificio\b"),
    ("chalet", r"\b(chalet|unifamil\w*|adosad[oa]|paread[oa]|villa)\b"),
    ("casa", r"\b(casa|vivienda de pueblo|casa de pueblo)\b"),
    ("piso", r"\b(piso|apartamento|atico|duplex|estudio|loft|vivienda)\b"),
]


def detect_type(text: str) -> str:
    """Tipología por la primera mención en el texto (la más relevante suele ir
    primero: "VIVIENDA con plaza de garaje" -> vivienda)."""
    t = strip_accents(text).lower()
    found = []
    for name, pat in TYPE_PATTERNS:
        m = re.search(pat, t)
        if m:
            found.append((m.start(), name))
    if not found:
        return "otros"
    found.sort()
    first_pos, first = found[0]
    if first == "piso":
        # "vivienda unifamiliar", "vivienda de pueblo" -> tipología más específica
        for pos, name in found[1:]:
            if name in ("chalet", "casa") and pos - first_pos < 40:
                return name
    return first


def is_residential(ptype: str) -> bool:
    return ptype in {"piso", "casa", "chalet"}


CONDITION_PATTERNS = [
    ("a_reformar", r"\b(a reformar|para reformar|necesita reforma|reforma integral|para rehabilitar|a rehabilitar|ruina|mal estado|derribo)\b"),
    ("a_estrenar", r"\b(a estrenar|obra nueva|nueva construccion|recien construid)\b"),
    ("buen_estado", r"\b(buen estado|reformad[oa]|para entrar a vivir|listo para entrar|impecable|perfecto estado)\b"),
]


def detect_condition(text: str) -> str | None:
    t = strip_accents(text).lower()
    for name, pat in CONDITION_PATTERNS:
        if re.search(pat, t):
            return name
    return None


# --------------------------------------------------------------------------
# Circunstancias especiales (sección 3 del pliego)
# --------------------------------------------------------------------------
FLAG_PATTERNS: dict[str, tuple[str, str]] = {
    "ocupado": (r"\b(ocupad[oa]|okupa|ocupacion ilegal|sin titulo|ocupantes)\b", "Inmueble ocupado o con ocupantes sin título"),
    "con_inquilino": (r"\b(con inquilino|alquilad[oa]|arrendad[oa]|contrato de alquiler en vigor|renta antigua|con arrendatario)\b", "Inmueble con arrendatario"),
    "sin_posesion": (r"\b(sin posesion|no se entrega la posesion|sin llaves|posesion no disponible)\b", "Sin posesión inmediata"),
    "cesion_remate": (r"\b(cesion de remate|cesion de credito)\b", "Cesión de remate / crédito"),
    "nuda_propiedad": (r"\bnuda propiedad\b", "Nuda propiedad (usufructo ajeno)"),
    "proindiviso": (r"\b(proindiviso|pro indiviso|\d{1,2}([.,]\d+)? ?% (del )?pleno dominio|participacion indivisa|mitad indivisa|cuota indivisa)\b", "Proindiviso / participación parcial"),
    "usufructo": (r"\busufructo\b", "Usufructo"),
    "sin_ascensor": (r"\b(sin ascensor|no tiene ascensor)\b", "Sin ascensor"),
    "sin_visita": (r"\b(no visitable|sin visita|no se puede visitar|no admite visitas)\b", "No visitable"),
    "cargas": (r"\b(cargas|embargo|hipoteca pendiente|deudas? de comunidad|afecciones)\b", "Posibles cargas o deudas"),
    "problema_registral": (r"\b(no inscrit[oa]|sin inscribir|inmatriculacion|exceso de cabida|sin escritura)\b", "Situación registral a revisar"),
    "problema_urbanistico": (r"\b(fuera de ordenacion|sin licencia|ilegal|expediente urbanistico|sin cedula|sin cedula de habitabilidad|sin primera ocupacion)\b", "Posible problema urbanístico"),
    "sin_financiacion": (r"\b(solo contado|no hipotecable|sin financiacion|pago al contado)\b", "Limitaciones de financiación"),
    "bancario": (r"\b(entidad bancaria|activo bancario|procedente de banco|servihabitat|solvia|aliseda|altamira|haya real estate|sareb|anticipa|hipoges|diglo|casa 47)\b", "Activo bancario / servicer"),
    "subasta": (r"\b(subasta)\b", "Subasta"),
    "cambio_uso": (r"\b(cambio de uso|posibilidad de vivienda|convertir en vivienda|transformar en vivienda)\b", "Local susceptible de cambio de uso"),
    "reforma": (r"\b(a reformar|para reformar|necesita reforma|reforma integral|rehabilitar)\b", "Necesita reforma"),
}


def detect_flags(text: str) -> dict[str, dict]:
    t = strip_accents(text).lower()
    flags: dict[str, dict] = {}
    for key, (pat, label) in FLAG_PATTERNS.items():
        m = re.search(pat, t)
        if m:
            # Negaciones simples: "no ocupado", "libre de cargas", "sin cargas"
            pre = t[max(0, m.start() - 12):m.start()]
            if key in {"ocupado", "cargas", "con_inquilino"} and re.search(r"(no |libre de |sin |libres de )$", pre):
                continue
            flags[key] = {"label": label, "status": INFERRED, "evidence": t[max(0, m.start() - 40):m.end() + 40].strip()}
    return flags


def ownership_share(text: str) -> float | None:
    """Detecta porcentajes de propiedad: '50 % PLENO DOMINIO' -> 0.5."""
    t = strip_accents(text).lower()
    m = re.search(r"(\d{1,3}(?:[.,]\d+)?)\s?%\s*(?:del\s+)?(?:pleno dominio|de la propiedad|propiedad|nuda|usufructo|vivienda|indivis)", t)
    if not m:
        m = re.search(r"^\s*(\d{1,3}(?:[.,]\d+)?)\s?%", t)
    if m:
        v = float(m.group(1).replace(",", "."))
        if 0 < v < 100:
            return v / 100.0
    if re.search(r"\bmitad indivisa\b", t):
        return 0.5
    return None


# --------------------------------------------------------------------------
# Normalización de un anuncio
# --------------------------------------------------------------------------

def normalize_listing(lst: Listing, geo=None) -> Listing:
    text = " ".join(filter(None, [lst.title, lst.description]))
    if lst.property_type in (None, "", "otros"):
        lst.property_type = detect_type(text)
        lst.provenance.setdefault("property_type", INFERRED)
    if not lst.condition:
        c = detect_condition(text)
        lst.condition = c or "desconocido"
        lst.provenance.setdefault("condition", INFERRED if c else "desconocido")
    for k, v in detect_flags(text).items():
        lst.flags.setdefault(k, v)
    if lst.lift is False:
        lst.flags.setdefault("sin_ascensor", {"label": "Sin ascensor", "status": DECLARED, "evidence": "campo ascensor=no"})
    if lst.condition == "a_reformar":
        lst.flags.setdefault("reforma", {"label": "Necesita reforma", "status": lst.provenance.get("condition", INFERRED),
                                         "evidence": "estado de conservación"})
    if lst.operation == "subasta":
        lst.flags.setdefault("subasta", {"label": "Subasta", "status": OBSERVED, "evidence": lst.source})
        share = lst.auction.get("ownership_share")
        if share is None:
            share = ownership_share(text)
            if share is not None:
                lst.auction["ownership_share"] = share
        if share is not None and share < 1:
            lst.flags.setdefault("proindiviso", {"label": f"Se subasta solo el {share:.1%} del inmueble",
                                                  "status": OBSERVED, "evidence": text[:120]})
    if lst.is_bank:
        lst.flags.setdefault("bancario", {"label": "Activo bancario / servicer", "status": DECLARED, "evidence": lst.advertiser})
    if geo is not None and not lst.municipality:
        guess = geo.guess_municipality(" ".join([lst.address, text]))
        if guess:
            lst.municipality = guess
            lst.provenance["municipality"] = INFERRED
    if geo is not None and lst.municipality:
        lst.municipality = geo.canonical_name(lst.municipality)
        m = geo.find(lst.municipality)
        if m and not lst.province:
            lst.province = m.province
    if lst.postal_code:
        lst.postal_code = re.sub(r"\D", "", str(lst.postal_code))[:5]
    for attr in ("surface_built", "surface_useful", "price"):
        v = getattr(lst, attr)
        if v is not None and v <= 0:
            setattr(lst, attr, None)
    return lst


def validate_listing(lst: Listing) -> list[str]:
    """Validación de datos: devuelve avisos (no excluye)."""
    w = []
    if lst.price is None:
        w.append("precio desconocido")
    if not (lst.surface_built or lst.surface_useful):
        w.append("superficie desconocida")
    if not lst.municipality:
        w.append("municipio desconocido")
    pm2 = lst.price_m2
    if pm2 is not None and lst.operation == "venta" and is_residential(lst.property_type) and not (150 <= pm2 <= 15000):
        w.append(f"precio/m² anómalo ({pm2:.0f} €/m²): revisar")
    if pm2 is not None and lst.operation == "alquiler" and not (2 <= pm2 <= 60):
        w.append(f"alquiler/m² anómalo ({pm2:.1f} €/m²): revisar")
    if lst.surface_built and lst.surface_useful and lst.surface_useful > lst.surface_built * 1.05:
        w.append("superficie útil mayor que construida")
    return w
