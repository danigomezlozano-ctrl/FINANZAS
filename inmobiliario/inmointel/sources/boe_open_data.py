"""Detección automática de nuevas subastas judiciales mediante la API oficial
de datos abiertos del BOE (https://www.boe.es/datosabiertos/).

Cada anuncio de subasta judicial se publica en la Sección IV del BOE con el
identificador del Portal de Subastas (SUB-XX-AAAA-NNNNN). El BOE indica la
localidad del juzgado, no la del inmueble; por eso se vigilan los partidos
judiciales configurados y se generan enlaces al portal para su revisión
(la ficha del inmueble se importa en modo asistido, ver boe_subastas.py).

Las subastas de la AEAT y la Seguridad Social se publican directamente en el
Portal de Subastas y no siempre tienen anuncio individual en el BOE.
"""
from __future__ import annotations

import re
import time
from datetime import date, timedelta

import requests
from bs4 import BeautifulSoup

from ..logging_setup import get_logger
from ..models import now_iso
from ..normalize import strip_accents
from .base import AUTOMATIC, Source, SourceResult

log = get_logger("boe_open_data")

SUMARIO = "https://www.boe.es/datosabiertos/api/boe/sumario/{d}"
TXT = "https://www.boe.es/diario_boe/txt.php?id={id}"

# Sedes de partidos judiciales de la provincia de Toledo
DEFAULT_COURTS = ["TOLEDO", "ILLESCAS", "TORRIJOS", "ORGAZ", "OCANA", "TALAVERA DE LA REINA",
                  "QUINTANAR DE LA ORDEN"]


def _walk(o, path, out):
    if isinstance(o, dict):
        if "identificador" in o and "titulo" in o:
            out.append((path, o))
        for k, v in o.items():
            _walk(v, path + [o.get("nombre") if isinstance(o.get("nombre"), str) else k], out)
    elif isinstance(o, list):
        for x in o:
            _walk(x, path, out)


def judicial_items(sumario_json: dict) -> list[dict]:
    items = []
    _walk(sumario_json, [], items)
    out = []
    for path, it in items:
        p = " ".join(str(x) for x in path)
        if "IV. Administraci" in p and it["identificador"].startswith("BOE-B"):
            out.append({"id": it["identificador"], "court_town": it["titulo"], "section": path[-1] if path else "",
                        "url": it.get("url_html") or TXT.format(id=it["identificador"])})
    return out


def parse_edict(text: str) -> dict:
    m = re.search(r"(SUB-[A-Z]{2}-\d{4}-[A-Z0-9]+)", text)
    return {"sub_id": m.group(1) if m else None, "is_auction": "subasta" in text.lower(),
            "summary": text[:400]}


class BOEOpenDataSource(Source):
    name = "boe_datos_abiertos"
    label = "BOE datos abiertos (anuncios de subastas judiciales)"
    mode = AUTOMATIC

    def __init__(self, cfg, db=None, geo=None, courts: list[str] | None = None, session=None):
        super().__init__(cfg, db, geo)
        self.courts = courts or cfg.get("sources", {}).get("boe_open_data", {}).get("courts") or DEFAULT_COURTS
        self.http = session or requests.Session()
        self.http.headers.update({"User-Agent": cfg["general"]["user_agent"], "Accept": "application/json"})

    def fetch(self, params=None) -> SourceResult:
        res = SourceResult(self.name)
        days = int(self.cfg["sources"]["boe_open_data"].get("days_back", 7))
        notices = []
        courts_n = {strip_accents(c).upper() for c in self.courts}
        for i in range(days):
            d = (date.today() - timedelta(days=i)).strftime("%Y%m%d")
            key = f"boe_sumario:{d}"
            data = self.db.cache_get(key) if self.db is not None else None
            if data is None:
                try:
                    r = self.http.get(SUMARIO.format(d=d), timeout=30)
                    if r.status_code == 404:  # sin BOE ese día (domingos)
                        continue
                    r.raise_for_status()
                    data = r.json()
                    if self.db is not None and i > 0:
                        self.db.cache_set(key, data)
                except Exception as e:
                    res.errors.append(f"sumario {d}: {e}")
                    continue
            for it in judicial_items(data):
                town = strip_accents(it["court_town"]).upper()
                if not any(c == town or town.startswith(c) for c in courts_n):
                    continue
                ckey = f"boe_edicto:{it['id']}"
                parsed = self.db.cache_get(ckey) if self.db is not None else None
                if parsed is None:
                    try:
                        time.sleep(0.5)
                        h = self.http.get(it["url"], timeout=30, headers={"Accept": "text/html"})
                        h.raise_for_status()
                        soup = BeautifulSoup(h.text, "lxml")
                        body = soup.select_one("#textoxslt") or soup
                        parsed = parse_edict(body.get_text(" ", strip=True))
                        if self.db is not None:
                            self.db.cache_set(ckey, parsed)
                    except Exception as e:
                        res.errors.append(f"{it['id']}: {e}")
                        continue
                if parsed.get("is_auction"):
                    notices.append({**it, **parsed, "date": d,
                                    "portal_url": f"https://subastas.boe.es/detalleSubasta.php?idSub={parsed['sub_id']}"
                                    if parsed.get("sub_id") else None})
        res.n_raw = len(notices)
        if self.db is not None and notices:
            self.db.replace_market_refs("boe_edicto", [
                {"municipality": n["court_town"].title(), "value": None, "unit": "", "period": n["date"],
                 "status": "observado", "obtained_at": now_iso(), "data": n} for n in notices], self.name)
        res.raw_notices = notices  # type: ignore[attr-defined]
        res.status = "ok" if not res.errors else ("parcial" if notices else "error")
        res.message = f"{len(notices)} anuncios de subasta en partidos judiciales vigilados ({days} días)"
        return res
