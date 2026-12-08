"""Portal de Subastas del BOE (subastas.boe.es): modo asistido.

El robots.txt del portal (consultado el 2026-12-08) contiene "Disallow: /",
es decir, NO autoriza el rastreo automatizado. Para respetarlo, el programa:

1. Genera enlaces directos a la búsqueda avanzada filtrada (provincia, tipo
   de bien, estado) para abrirlos en el navegador.
2. Importa las páginas que el usuario guarda desde su navegador (Ctrl+S) en
   data/import/boe/ : listados de resultados y fichas de detalle (pestañas
   "Información general" y "Lotes"/"Bienes").

El portal incluye subastas judiciales, notariales, de la Agencia Tributaria
(SUB-AT), de la Seguridad Social y de otras administraciones.
Las subastas nuevas se detectan además de forma automática mediante la API
oficial de datos abiertos del BOE (ver boe_open_data.py).
"""
from __future__ import annotations

import re
from collections import defaultdict
from pathlib import Path
from urllib.parse import urlencode

from bs4 import BeautifulSoup

from ..config import resolve_path
from ..logging_setup import get_logger
from ..models import OBSERVED, Listing
from ..normalize import detect_type, ownership_share, parse_bool, parse_number
from .base import ASSISTED, Source, SourceResult

log = get_logger("boe_subastas")

BASE = "https://subastas.boe.es"

ORIGIN_BY_PREFIX = {
    "SUB-JA": "Judicial (vía de apremio)",
    "SUB-JC": "Judicial (concursal)",
    "SUB-JV": "Judicial (voluntaria)",
    "SUB-JS": "Judicial",
    "SUB-NE": "Notarial",
    "SUB-NV": "Notarial (voluntaria)",
    "SUB-AT": "Agencia Tributaria",
    "SUB-SS": "Seguridad Social",
    "SUB-RC": "Registral",
    "SUB-OT": "Otras administraciones",
}

PROVINCE_CODES = {"toledo": "45", "madrid": "28", "ciudad real": "13", "avila": "05", "caceres": "10",
                  "cuenca": "16", "guadalajara": "19", "badajoz": "06"}


def search_url(province_code: str = "45", estado: str = "EJ", tipo_bien: str = "I",
               localidad: str | None = None) -> str:
    """Enlace a la búsqueda avanzada (estado EJ = celebrándose; PU = próxima apertura)."""
    q = {
        "campo[2]": "SUBASTA.ESTADO.CODIGO", "dato[2]": estado,
        "campo[3]": "BIEN.TIPO", "dato[3]": tipo_bien,
        "campo[8]": "BIEN.COD_PROVINCIA", "dato[8]": province_code,
        "page_hits": "500", "sort_field[0]": "SUBASTA.FECHA_FIN", "sort_order[0]": "asc", "accion": "Buscar",
    }
    if localidad:
        q.update({"campo[7]": "BIEN.LOCALIDAD", "dato[7]": localidad})
    return f"{BASE}/subastas_ava.php?{urlencode(q)}"


def detail_url(id_sub: str, ver: int = 1, lote: int | None = None) -> str:
    u = f"{BASE}/detalleSubasta.php?idSub={id_sub}&ver={ver}"
    if lote:
        u += f"&idLote={lote}"
    return u


def _kv_tables(soup) -> list[tuple[str, dict]]:
    """[(encabezado previo, {clave: valor})] para cada tabla th/td."""
    out = []
    for t in soup.find_all("table"):
        kv = {}
        for tr in t.find_all("tr"):
            th, td = tr.find("th"), tr.find("td")
            if th and td:
                kv[th.get_text(" ", strip=True)] = td.get_text(" ", strip=True)
        if kv:
            h = t.find_previous(["h3", "h4"])
            out.append((h.get_text(" ", strip=True) if h else "", kv))
    return out


def _id_sub(soup) -> str | None:
    a = soup.find("a", href=re.compile(r"idSub=SUB-"))
    if a:
        m = re.search(r"idSub=(SUB-[A-Z0-9-]+)", a["href"])
        if m:
            return m.group(1)
    m = re.search(r"SUB-[A-Z]{2}-\d{4}-[A-Z0-9]+", soup.get_text(" "))
    return m.group(0) if m else None


def parse_results_page(html: str) -> list[dict]:
    soup = BeautifulSoup(html, "lxml")
    out = []
    for li in soup.select("li.resultado-busqueda"):
        h3 = li.find("h3").get_text(" ", strip=True) if li.find("h3") else ""
        m = re.search(r"(SUB-[A-Z]{2}-\d{4}-[A-Z0-9]+)", h3)
        if not m:
            continue
        ps = [p.get_text(" ", strip=True) for p in li.find_all("p")]
        estado = next((p for p in ps if p.startswith("Estado")), "")
        expediente = next((p.split(":", 1)[1].strip() for p in ps if p.startswith("Expediente")), "")
        desc = ps[-1] if ps else ""
        fin = re.search(r"(\d{2}/\d{2}/\d{4})", estado)
        lotes = re.search(r"\((\d+) lotes\)", h3)
        out.append({"id": m.group(1), "autoridad": li.find("h4").get_text(" ", strip=True) if li.find("h4") else "",
                    "estado": estado, "fecha_fin": fin.group(1) if fin else None, "expediente": expediente,
                    "descripcion": desc, "lotes": int(lotes.group(1)) if lotes else 1})
    return out


def parse_detail_page(html: str) -> dict:
    """Devuelve {"id", "general": {...}, "lots": {n: {...}}} de una ficha guardada."""
    soup = BeautifulSoup(html, "lxml")
    sub_id = _id_sub(soup)
    general: dict = {}
    lots: dict[int, dict] = defaultdict(dict)
    current_lot = None
    for heading, kv in _kv_tables(soup):
        mlot = re.search(r"lote (\d+)", heading, re.I)
        if mlot:
            current_lot = int(mlot.group(1))
        if "Identificador" in kv or "Tipo de subasta" in kv:
            general.update(kv)
        elif "Descripción" in kv or "Valor Subasta" in kv or "Valor subasta" in kv:
            lots[current_lot or 1].update(kv)
        else:
            general.update(kv)
    # Bloque de lote en página sin encabezado explícito
    blk = soup.find(id=re.compile(r"idBloqueLote(\d+)"))
    if blk and not lots:
        n = int(re.search(r"(\d+)", blk["id"]).group(1))
        for _, kv in _kv_tables(blk):
            lots[n].update(kv)
    return {"id": sub_id, "general": general, "lots": dict(lots)}


def _origin(sub_id: str, tipo: str = "") -> str:
    for k, v in ORIGIN_BY_PREFIX.items():
        if sub_id.startswith(k):
            return v
    return tipo or "Desconocido"


def _date_es(s: str | None) -> str | None:
    if not s:
        return None
    m = re.search(r"ISO: ([0-9T:+\-]+)", s)
    if m:
        return m.group(1)
    m = re.search(r"(\d{2})[-/](\d{2})[-/](\d{4})", s)
    return f"{m.group(3)}-{m.group(2)}-{m.group(1)}" if m else None


def build_listings(results: list[dict], details: list[dict], fetched_at: str) -> list[Listing]:
    by_id: dict[str, dict] = {}
    for r in results:
        by_id.setdefault(r["id"], {"result": r, "general": {}, "lots": {}})
    for d in details:
        if not d.get("id"):
            continue
        e = by_id.setdefault(d["id"], {"result": None, "general": {}, "lots": {}})
        e["general"].update(d["general"])
        for n, kv in d["lots"].items():
            e["lots"].setdefault(n, {}).update(kv)
    out = []
    for sid, e in by_id.items():
        res, gen = e["result"] or {}, e["general"]
        lots = dict(e["lots"])
        # Lotes citados en el listado pero sin ficha guardada: no se pierden
        for k, txt in re.findall(r"Lote (\d+):\s*(.*?)(?=\s+Lote \d+:|$)", res.get("descripcion", "")):
            lots.setdefault(int(k), {"Descripción": txt.strip(), "_solo_listado": True})
        n_lots = max(res.get("lotes", 1), parse_number(gen.get("Lotes")) or 1)
        if not lots:
            lots = {1: {}}
        multi = n_lots > 1 or len(lots) > 1
        for n, lot in sorted(lots.items()):
            desc = lot.get("Descripción") or res.get("descripcion", "")
            ext = f"{sid}-L{n}" if multi else sid
            valor = parse_number(lot.get("Valor Subasta") or lot.get("Valor subasta") or gen.get("Valor subasta"))
            tas = parse_number(lot.get("Valor de tasación") or gen.get("Tasación"))
            pmin = parse_number(lot.get("Puja mínima") or gen.get("Puja mínima"))
            dep = parse_number(lot.get("Importe del depósito") or gen.get("Importe del depósito"))
            sin_puja_min = "sin puja mínima" in (lot.get("Puja mínima", "") + gen.get("Puja mínima", "")).lower()
            text_all = " ".join([desc, lot.get("Información adicional", ""), lot.get("Cargas", ""), res.get("descripcion", "")])
            municipality = (lot.get("Localidad") or "").strip().title()
            if not municipality:
                mm = re.search(r"\d{5}\s*[-–]?\s*([A-ZÁÉÍÓÚÑ][A-ZÁÉÍÓÚÑ ]+?)\s*(?:\(TOLEDO\)|TOLEDO|$)", res.get("descripcion", ""))
                municipality = mm.group(1).strip().title() if mm else ""
            cp = lot.get("Código Postal") or (re.search(r"\b(4[05]\d{3}|28\d{3})\b", text_all).group(1)
                                               if re.search(r"\b(4[05]\d{3}|28\d{3})\b", text_all) else "")
            share = ownership_share(desc) or ownership_share(res.get("descripcion", ""))
            posesion = lot.get("Situación posesoria")
            visitable = lot.get("Visitable")
            auction = {
                "id": sid, "lote": n, "origen": _origin(sid, gen.get("Tipo de subasta", "")),
                "tipo_subasta": gen.get("Tipo de subasta"), "autoridad": res.get("autoridad", ""),
                "estado": res.get("estado"), "fecha_inicio": _date_es(gen.get("Fecha de inicio")),
                "fecha_fin": _date_es(gen.get("Fecha de conclusión")) or _date_es(res.get("fecha_fin")),
                "cantidad_reclamada": parse_number(gen.get("Cantidad reclamada")),
                "valor_subasta": valor, "valor_tasacion": tas if tas else None,
                "puja_minima": None if sin_puja_min else pmin, "sin_puja_minima": sin_puja_min,
                "deposito": dep, "tramos": parse_number(lot.get("Tramos entre pujas") or gen.get("Tramos entre pujas")),
                "vivienda_habitual": parse_bool(lot.get("Vivienda habitual")),
                "situacion_posesoria": posesion, "visitable": visitable,
                "cargas": lot.get("Cargas"), "inscripcion_registral": lot.get("Inscripción registral"),
                "idufir": lot.get("IDUFIR"), "anuncio_boe": gen.get("Anuncio BOE"),
                "ownership_share": share, "expediente": res.get("expediente") or gen.get("Cuenta expediente"),
            }
            price = auction["puja_minima"] if auction["puja_minima"] else None
            lst = Listing(
                source="boe_subastas", external_id=ext, url=detail_url(sid, 3 if multi else 1, n if multi else None),
                operation="subasta", property_type=detect_type(desc), title=f"Subasta {ext}",
                description=desc, price=price, address=lot.get("Dirección", ""), municipality=municipality,
                province=(lot.get("Provincia") or "").strip().title(), postal_code=cp,
                cadastral_ref=(lot.get("Referencia catastral") or "").replace(" ", ""),
                advertiser=res.get("autoridad", ""), auction=auction, fetched_at=fetched_at,
                published_at=auction["fecha_inicio"],
            )
            lst.provenance.update({"price": OBSERVED, "auction": OBSERVED})
            if posesion:
                lst.flags["posesion"] = {"label": f"Situación posesoria: {posesion}", "status": OBSERVED, "evidence": posesion}
                if re.search(r"ocupad|terceros|no libre", posesion, re.I):
                    lst.flags["ocupado"] = {"label": "Ocupado según el portal", "status": OBSERVED, "evidence": posesion}
            if visitable and visitable.lower().startswith("no"):
                lst.flags["sin_visita"] = {"label": "No visitable", "status": OBSERVED, "evidence": visitable}
            if auction["cargas"] and not re.search(r"no constan|sin cargas", auction["cargas"], re.I):
                lst.flags["cargas"] = {"label": "Cargas declaradas en el portal", "status": OBSERVED,
                                       "evidence": auction["cargas"][:200]}
            out.append(lst)
    return out


class BOESavedPagesSource(Source):
    name = "boe_subastas"
    label = "Portal de Subastas del BOE (páginas guardadas)"
    mode = ASSISTED

    def __init__(self, cfg, db=None, geo=None, directory: Path | None = None):
        super().__init__(cfg, db, geo)
        self.directory = directory or resolve_path(cfg["general"]["import_dir"]) / "boe"

    def fetch(self, params=None) -> SourceResult:
        from ..models import now_iso
        res = SourceResult(self.name)
        if not self.directory.exists() or not any(self.directory.glob("*.htm*")):
            res.status = "sin_datos"
            res.message = (f"Guarde las páginas del portal en {self.directory}. Búsqueda Toledo: {search_url('45')}")
            return res
        results, details = [], []
        for f in sorted(self.directory.glob("*.htm*")):
            try:
                html = f.read_text(encoding="utf-8", errors="replace")
                r = parse_results_page(html)
                if r:
                    results.extend(r)
                else:
                    details.append(parse_detail_page(html))
            except Exception as e:
                res.errors.append(f"{f.name}: {e}")
        res.listings = build_listings(results, details, now_iso())
        res.n_raw = len(res.listings)
        res.status = "ok" if not res.errors else "parcial"
        res.message = f"{len(results)} subastas en listados, {len(details)} fichas de detalle"
        return res
