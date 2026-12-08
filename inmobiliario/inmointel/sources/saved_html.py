"""Importación de fichas de anuncios guardadas desde el navegador.

Para webs sin API (agencias locales, comercializadores bancarios, portales),
el usuario puede guardar la página de un anuncio (Ctrl+S) en
data/import/html/. Se extraen los datos estructurados schema.org (JSON-LD) y,
en su defecto, patrones de texto (precio, m², habitaciones...).
No se descarga nada de Internet: solo se leen ficheros locales.
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from bs4 import BeautifulSoup

from ..config import resolve_path
from ..models import DECLARED, INFERRED, Listing
from ..normalize import parse_number, strip_accents
from .base import ASSISTED, Source, SourceResult


def _jsonld(soup) -> list[dict]:
    out = []
    for s in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(s.string or "")
        except Exception:
            continue
        stack = data if isinstance(data, list) else [data]
        while stack:
            d = stack.pop()
            if isinstance(d, dict):
                out.append(d)
                for v in d.values():
                    if isinstance(v, (dict, list)):
                        stack.extend(v if isinstance(v, list) else [v])
    return out


def parse_listing_html(html: str, filename: str = "") -> Listing:
    soup = BeautifulSoup(html, "lxml")
    canon = soup.find("link", rel="canonical")
    og_url = soup.find("meta", property="og:url")
    url = (canon.get("href") if canon else None) or (og_url.get("content") if og_url else "") or ""
    title = (soup.find("meta", property="og:title") or {}).get("content") if soup.find("meta", property="og:title") else (
        soup.title.get_text(strip=True) if soup.title else "")
    desc_meta = soup.find("meta", attrs={"name": "description"})
    text = soup.get_text(" ", strip=True)
    price = surface = rooms = baths = None
    address = municipality = postal = ""
    lat = lon = None
    status_price = DECLARED
    for d in _jsonld(soup):
        offers = d.get("offers") if isinstance(d.get("offers"), dict) else None
        if offers and offers.get("price") and price is None:
            price = parse_number(offers.get("price"))
        if d.get("price") and price is None:
            price = parse_number(d.get("price"))
        fs = d.get("floorSize")
        if isinstance(fs, dict) and surface is None:
            surface = parse_number(fs.get("value"))
        rooms = rooms or (int(parse_number(d["numberOfRooms"])) if d.get("numberOfRooms") and parse_number(d["numberOfRooms"]) else None)
        baths = baths or (int(parse_number(d.get("numberOfBathroomsTotal"))) if d.get("numberOfBathroomsTotal") else None)
        addr = d.get("address")
        if isinstance(addr, dict):
            address = address or addr.get("streetAddress", "")
            municipality = municipality or addr.get("addressLocality", "")
            postal = postal or addr.get("postalCode", "")
        geo = d.get("geo")
        if isinstance(geo, dict) and lat is None:
            lat, lon = parse_number(geo.get("latitude")), parse_number(geo.get("longitude"))
    t = strip_accents(text).lower()
    if price is None:
        m = re.search(r"(\d{1,3}(?:[.\s]\d{3})+|\d{4,7})\s?(?:€|eur)", t)
        price = parse_number(m.group(1)) if m else None
        status_price = INFERRED
    if surface is None:
        m = re.search(r"(\d{2,4}(?:[.,]\d+)?)\s?m(?:2|²| cuadrados)", text)
        surface = parse_number(m.group(1)) if m else None
    if rooms is None:
        m = re.search(r"(\d{1,2})\s?(?:habitaciones|habs?\.?|dormitorios)", t)
        rooms = int(m.group(1)) if m else None
    if baths is None:
        m = re.search(r"(\d{1,2})\s?banos?", t)
        baths = int(m.group(1)) if m else None
    op = "alquiler" if re.search(r"\b(alquiler|€/mes|eur/mes|al mes)\b", t[:3000]) else "venta"
    ext = hashlib.sha1((url or filename).encode()).hexdigest()[:12]
    host = re.sub(r"^https?://(www\.)?", "", url).split("/")[0] if url else "web_guardada"
    lst = Listing(source=host.split(".")[0] or "web_guardada", external_id=ext, url=url, operation=op,
                  title=title or "", description=(desc_meta.get("content") if desc_meta else "") or text[:1500],
                  price=price, surface_built=surface, rooms=rooms, baths=baths, address=address,
                  municipality=municipality, postal_code=postal, lat=lat, lon=lon,
                  location_precision="aproximada" if lat else "desconocida",
                  photos=[m.get("content") for m in soup.find_all("meta", property="og:image") if m.get("content")])
    lst.provenance.update({"price": status_price, "surface_built": DECLARED if surface else "desconocido"})
    lst.raw = {"file": filename, "parser": "saved_html"}
    return lst


class SavedHTMLSource(Source):
    name = "web_guardada"
    label = "Fichas web guardadas (agencias, bancos, portales)"
    mode = ASSISTED

    def __init__(self, cfg, db=None, geo=None, directory: Path | None = None):
        super().__init__(cfg, db, geo)
        self.directory = directory or resolve_path(cfg["general"]["import_dir"]) / "html"

    def fetch(self, params=None) -> SourceResult:
        res = SourceResult(self.name)
        files = sorted(self.directory.glob("*.htm*")) if self.directory.exists() else []
        if not files:
            res.status = "sin_datos"
            res.message = f"Sin fichas guardadas en {self.directory}"
            return res
        for f in files:
            try:
                res.listings.append(parse_listing_html(f.read_text(encoding="utf-8", errors="replace"), f.name))
                res.n_raw += 1
            except Exception as e:
                res.errors.append(f"{f.name}: {e}")
        res.status = "ok" if not res.errors else "parcial"
        res.message = f"{len(res.listings)} fichas"
        return res
