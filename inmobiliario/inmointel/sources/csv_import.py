"""Importación de anuncios desde CSV/Excel.

Es la vía universal para incorporar fuentes que no permiten integración
automática (portales, agencias locales, comercializadores bancarios): el
usuario exporta o anota los anuncios en la plantilla y el programa los
importa, normaliza, deduplica y analiza.

Plantilla: data/import/PLANTILLA_anuncios.csv (se genera con `inmointel template`).
"""
from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd

from ..config import resolve_path
from ..logging_setup import get_logger
from ..models import DECLARED, Listing
from ..normalize import parse_bool, parse_number
from .base import ASSISTED, Source, SourceResult

log = get_logger("csv_import")

TEMPLATE_COLUMNS = [
    "fuente", "id_anuncio", "url", "operacion", "tipo", "titulo", "descripcion", "precio",
    "superficie_construida", "superficie_util", "habitaciones", "banos", "planta", "ascensor",
    "garaje", "trastero", "estado", "anio_construccion", "certificado_energetico", "direccion",
    "municipio", "provincia", "barrio", "codigo_postal", "lat", "lon", "fecha_publicacion",
    "fecha_actualizacion", "anunciante", "bancario", "comunidad_mes", "ibi_anual",
    "referencia_catastral", "fotos",
]

ALIASES = {
    "fuente": ["fuente", "source", "portal"],
    "id_anuncio": ["id_anuncio", "id", "referencia", "ref", "propertycode", "codigo"],
    "url": ["url", "enlace", "link"],
    "operacion": ["operacion", "operation", "tipo_operacion"],
    "tipo": ["tipo", "tipologia", "propertytype", "tipo_inmueble"],
    "titulo": ["titulo", "title"],
    "descripcion": ["descripcion", "description", "texto"],
    "precio": ["precio", "price", "precio_eur", "renta", "alquiler"],
    "superficie_construida": ["superficie_construida", "m2_construidos", "size", "superficie", "m2"],
    "superficie_util": ["superficie_util", "m2_utiles"],
    "habitaciones": ["habitaciones", "dormitorios", "rooms"],
    "banos": ["banos", "baños", "bathrooms"],
    "planta": ["planta", "floor"],
    "ascensor": ["ascensor", "haslift", "lift"],
    "garaje": ["garaje", "parking", "parkingspace"],
    "trastero": ["trastero", "storage"],
    "estado": ["estado", "status", "conservacion"],
    "anio_construccion": ["anio_construccion", "año_construccion", "ano_construccion", "year_built"],
    "certificado_energetico": ["certificado_energetico", "energia", "energy"],
    "direccion": ["direccion", "address"],
    "municipio": ["municipio", "municipality", "localidad", "poblacion"],
    "provincia": ["provincia", "province"],
    "barrio": ["barrio", "district", "neighborhood", "zona"],
    "codigo_postal": ["codigo_postal", "cp", "postalcode"],
    "lat": ["lat", "latitude", "latitud"],
    "lon": ["lon", "lng", "longitude", "longitud"],
    "fecha_publicacion": ["fecha_publicacion", "publicado", "published"],
    "fecha_actualizacion": ["fecha_actualizacion", "actualizado", "updated"],
    "anunciante": ["anunciante", "agencia", "advertiser"],
    "bancario": ["bancario", "banco", "is_bank"],
    "comunidad_mes": ["comunidad_mes", "comunidad", "gastos_comunidad"],
    "ibi_anual": ["ibi_anual", "ibi"],
    "referencia_catastral": ["referencia_catastral", "ref_catastral", "rc"],
    "fotos": ["fotos", "photos", "imagenes"],
}

CONDITION_MAP = {
    "a estrenar": "a_estrenar", "obra nueva": "a_estrenar", "nuevo": "a_estrenar", "newdevelopment": "a_estrenar",
    "buen estado": "buen_estado", "good": "buen_estado", "reformado": "buen_estado", "segunda mano/buen estado": "buen_estado",
    "a reformar": "a_reformar", "renew": "a_reformar", "para reformar": "a_reformar", "segunda mano/para reformar": "a_reformar",
}

TYPE_MAP = {
    "piso": "piso", "flat": "piso", "apartamento": "piso", "atico": "piso", "ático": "piso", "duplex": "piso",
    "dúplex": "piso", "estudio": "piso", "penthouse": "piso", "studio": "piso",
    "casa": "casa", "house": "casa", "chalet": "chalet", "chalet adosado": "chalet", "chalet pareado": "chalet",
    "chalet independiente": "chalet", "unifamiliar": "chalet", "countryhouse": "casa", "casa rural": "casa",
    "local": "local", "premises": "local", "oficina": "local", "office": "local",
    "garaje": "garaje", "garage": "garaje", "trastero": "trastero", "storageroom": "trastero",
    "terreno": "solar", "solar": "solar", "land": "solar", "nave": "nave", "edificio": "edificio", "building": "edificio",
}


def _norm_col(c: str) -> str:
    from ..normalize import strip_accents
    return strip_accents(str(c)).strip().lower().replace(" ", "_")


def map_columns(df: pd.DataFrame) -> dict[str, str]:
    cols = {_norm_col(c): c for c in df.columns}
    mapping = {}
    for canonical, aliases in ALIASES.items():
        for a in aliases:
            a2 = _norm_col(a)
            if a2 in cols:
                mapping[canonical] = cols[a2]
                break
    return mapping


def _val(row, mapping, key):
    col = mapping.get(key)
    if col is None:
        return None
    v = row[col]
    if v is None or (isinstance(v, float) and pd.isna(v)) or (isinstance(v, str) and not v.strip()):
        return None
    return v


def row_to_listing(row, mapping, default_source: str, default_operation: str) -> Listing:
    g = lambda k: _val(row, mapping, k)  # noqa: E731
    src = str(g("fuente") or default_source).strip().lower().replace(" ", "_")
    ext = g("id_anuncio")
    url = str(g("url") or "")
    if ext is None:
        basis = url or f"{g('direccion')}|{g('municipio')}|{g('precio')}|{g('superficie_construida')}"
        ext = hashlib.sha1(basis.encode("utf-8")).hexdigest()[:12]
    op = str(g("operacion") or default_operation).strip().lower()
    op = {"sale": "venta", "rent": "alquiler", "compra": "venta", "compraventa": "venta"}.get(op, op)
    if op not in ("venta", "alquiler", "subasta"):
        op = default_operation
    ptype_raw = str(g("tipo") or "").strip().lower()
    estado = str(g("estado") or "").strip().lower()
    prov = {}
    lst = Listing(
        source=src, external_id=str(ext), url=url, operation=op,
        property_type=TYPE_MAP.get(ptype_raw, "otros"),
        title=str(g("titulo") or ""), description=str(g("descripcion") or ""),
        price=parse_number(g("precio")),
        surface_built=parse_number(g("superficie_construida")),
        surface_useful=parse_number(g("superficie_util")),
        rooms=int(parse_number(g("habitaciones"))) if parse_number(g("habitaciones")) is not None else None,
        baths=int(parse_number(g("banos"))) if parse_number(g("banos")) is not None else None,
        floor=str(g("planta")) if g("planta") is not None else None,
        lift=parse_bool(g("ascensor")), garage=parse_bool(g("garaje")), storage=parse_bool(g("trastero")),
        condition=CONDITION_MAP.get(estado) if estado else None,
        year_built=int(parse_number(g("anio_construccion"))) if parse_number(g("anio_construccion")) else None,
        energy_cert=str(g("certificado_energetico")) if g("certificado_energetico") else None,
        address=str(g("direccion") or ""), municipality=str(g("municipio") or "").strip(),
        province=str(g("provincia") or "").strip(), district=str(g("barrio") or "").strip(),
        postal_code=str(g("codigo_postal") or "").split(".")[0],
        lat=parse_number(g("lat")), lon=parse_number(g("lon")),
        published_at=str(g("fecha_publicacion")) if g("fecha_publicacion") else None,
        updated_at=str(g("fecha_actualizacion")) if g("fecha_actualizacion") else None,
        advertiser=str(g("anunciante") or ""), is_bank=parse_bool(g("bancario")),
        community_fee=parse_number(g("comunidad_mes")), ibi_annual=parse_number(g("ibi_anual")),
        cadastral_ref=str(g("referencia_catastral") or ""),
        photos=[p.strip() for p in str(g("fotos") or "").split("|") if p.strip()],
    )
    for k in ("price", "surface_built", "surface_useful", "rooms", "baths", "lift", "garage", "condition",
              "year_built", "community_fee", "ibi_annual"):
        if getattr(lst, k) is not None:
            prov[k] = DECLARED
    lst.provenance.update(prov)
    if lst.lat is not None and lst.lon is not None:
        lst.location_precision = "aproximada"
    return lst


def read_table(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in (".xlsx", ".xls"):
        return pd.read_excel(path)
    for enc in ("utf-8-sig", "latin-1"):
        try:
            return pd.read_csv(path, sep=None, engine="python", encoding=enc)
        except UnicodeDecodeError:
            continue
    raise ValueError(f"No se pudo leer {path}")


class CSVImportSource(Source):
    name = "csv_import"
    label = "Importación CSV/Excel (portales, agencias, bancos)"
    mode = ASSISTED

    def __init__(self, cfg, db=None, geo=None, files: list[Path] | None = None):
        super().__init__(cfg, db, geo)
        self.files = files

    def _files(self) -> list[Path]:
        if self.files is not None:
            return self.files
        d = resolve_path(self.cfg["general"]["import_dir"])
        if not d.exists():
            return []
        return sorted(p for p in d.glob("*") if p.suffix.lower() in (".csv", ".xlsx", ".xls")
                      and not p.name.upper().startswith("PLANTILLA"))

    def fetch(self, params=None) -> SourceResult:
        res = SourceResult(self.name)
        files = self._files()
        if not files:
            res.status = "sin_datos"
            res.message = "No hay ficheros en la carpeta de importación"
            return res
        for f in files:
            try:
                df = read_table(f)
            except Exception as e:
                res.errors.append(f"{f.name}: {e}")
                continue
            mapping = map_columns(df)
            fname = f.stem.lower()
            default_op = "alquiler" if "alquiler" in fname or "rent" in fname else (
                "subasta" if "subasta" in fname else "venta")
            default_src = fname.split("_")[0] if "_" in fname else fname
            for i, row in df.iterrows():
                res.n_raw += 1
                try:
                    lst = row_to_listing(row, mapping, default_src, default_op)
                    lst.raw = {"file": f.name, "row": int(i)}
                    res.listings.append(lst)
                except Exception as e:
                    res.errors.append(f"{f.name} fila {i}: {e}")
        res.status = "ok" if not res.errors else ("parcial" if res.listings else "error")
        res.message = f"{len(files)} fichero(s), {len(res.listings)} anuncios"
        return res


def write_template(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(columns=TEMPLATE_COLUMNS).to_csv(path, index=False, encoding="utf-8-sig")
    return path
