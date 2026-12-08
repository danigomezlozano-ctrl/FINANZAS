"""Interfaz de línea de comandos.

Ejemplos:
  python -m inmointel update                       # consultar fuentes e importar
  python -m inmointel search --max-price 100000    # buscar (Toledo + 35 km por defecto)
  python -m inmointel search --max-price 100000 --radius 35 --ltv 0.7 --rate 0.03 --excel
  python -m inmointel update --loop                # actualización periódica
  python -m inmointel template                     # plantilla CSV de importación
  python -m inmointel sources                      # catálogo de fuentes y su estado
  python -m inmointel boe-links                    # enlaces de búsqueda del Portal de Subastas
  python -m inmointel backup
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime

from .config import load_config, resolve_path
from .models import SearchParams


def _params(a) -> SearchParams:
    return SearchParams(
        max_price=a.max_price, total_budget=a.budget, center=a.center, radius_km=a.radius,
        municipalities=a.municipalities or [], postal_codes=a.postal_codes or [], max_drive_minutes=a.max_drive,
        equity=a.equity, ltv=a.ltv, interest_rate=a.rate, term_years=a.term, strategy=a.strategy,
        horizon_years=a.horizon, target_yield=a.target_yield, buyer=a.buyer, property_types=a.types or [])


def _fmt(v, pct=False):
    if v is None:
        return "-"
    return f"{v:.1%}" if pct else f"{v:,.0f}"


def cmd_search(a, cfg):
    from .export import export_csv, export_excel
    from .pipeline import Engine
    e = Engine(cfg)
    if a.update:
        e.update()
    res = e.search(_params(a), send_alerts=a.alerts)
    rows = res["analyses"]
    print(f"\n{len(rows)} inmuebles (ordenados por puntuación; ninguno descartado por estado, ocupación o rentabilidad)\n")
    print(f"{'Punt.':>6} {'Municipio':<18} {'Tipo':<8} {'Precio':>10} {'Alq./mes':>9} {'R.neta':>7} {'CF/mes':>7} {'Conf.':<12} Riesgos")
    for r in rows:
        ind = ((r.get("financials") or {}).get("indicators")) or {}
        sc = (r.get("score") or {}).get("total")
        price_txt = _fmt(r.get("price") or r.get("entry_price"))
        if r.get("operation") == "subasta" and not r.get("entry_price"):
            price_txt = "sin mín." if r.get("entry_price") == 0 else "?"
        print(f"{(f'{sc:.0f}' if sc is not None else 'n/c'):>6} {str(r.get('municipality'))[:18]:<18} {str(r.get('property_type'))[:8]:<8} "
              f"{price_txt:>10} {_fmt(((r.get('rent') or {}).get('monthly') or {}).get('central')):>9} "
              f"{_fmt(ind.get('net_yield_pre_tax'), True):>7} {_fmt(ind.get('cash_flow_monthly_post_tax')):>7} "
              f"{str(r.get('confidence')):<12} {'; '.join(r.get('risks') or [])[:60]}")
    cov = res["coverage"]
    print("\nCOBERTURA:", json.dumps({k: v for k, v in cov.items() if k not in ("sources", "fuentes_no_automaticas")},
                                     ensure_ascii=False, indent=1, default=str))
    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    out = resolve_path(cfg["general"]["export_dir"])
    if a.excel:
        print("Excel:", export_excel(rows, out / f"busqueda_{stamp}.xlsx", cov))
    if a.csv:
        print("CSV:", export_csv(rows, out / f"busqueda_{stamp}.csv"))


def cmd_update(a, cfg):
    from .export import backup
    from .pipeline import Engine
    e = Engine(cfg)
    while True:
        u = e.update()
        for r in u["sources"] + u["references"]:
            print(f"{r['source']:<22} {r['status']:<14} {r['n_items']:>5}  {r.get('message','')}")
            for err in r.get("errors", [])[:3]:
                print("   !", err)
        print(f"Eventos: {len(u['events'])} | anuncios obtenidos: {u['n_listings_fetched']}")
        if a.max_price:
            res = e.search(SearchParams(max_price=a.max_price), send_alerts=True)
            print(f"Búsqueda de vigilancia: {len(res['analyses'])} inmuebles; alertas: {len(res['alerts'])}")
        backup(cfg)
        if not a.loop:
            break
        hours = float(cfg["general"]["update_every_hours"])
        print(f"Siguiente actualización en {hours} h")
        time.sleep(hours * 3600)


def cmd_sources(a, cfg):
    from .sources.registry import CATALOG
    for s in CATALOG:
        print(f"[{s['modo']:<22}] {s['nombre']}\n    {s['integracion']}\n    Alternativa: {s['alternativa']}\n    Verificado: {s['verificado']}")


def cmd_template(a, cfg):
    from .sources.csv_import import write_template
    p = write_template(resolve_path(cfg["general"]["import_dir"]) / "PLANTILLA_anuncios.csv")
    ref = resolve_path(cfg["general"]["import_dir"]) / "PLANTILLA_referencias_mercado.csv"
    ref.write_text("tipo,municipio,barrio,valor,unidad,periodo,fuente\n", encoding="utf-8-sig")
    print("Plantillas:", p, ref)


def cmd_boe_links(a, cfg):
    from .sources.boe_subastas import search_url
    print("Celebrándose (inmuebles, provincia de Toledo):\n ", search_url("45", "EJ"))
    print("Próxima apertura:\n ", search_url("45", "PU"))
    print("Guarde el listado y las fichas (pestañas 'Información general' y 'Lotes') en",
          resolve_path(cfg["general"]["import_dir"]) / "boe")


def cmd_backup(a, cfg):
    from .export import backup
    print(backup(cfg) or "No hay base de datos todavía")


def build_parser():
    p = argparse.ArgumentParser(prog="inmointel", description="Inteligencia inmobiliaria Toledo y alrededores")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("search", help="buscar y analizar")
    s.add_argument("--max-price", type=float, required=True)
    s.add_argument("--budget", type=float)
    s.add_argument("--center")
    s.add_argument("--radius", type=float)
    s.add_argument("--municipalities", nargs="*")
    s.add_argument("--postal-codes", nargs="*")
    s.add_argument("--max-drive", type=float, help="minutos por carretera desde el centro")
    s.add_argument("--equity", type=float)
    s.add_argument("--ltv", type=float)
    s.add_argument("--rate", type=float)
    s.add_argument("--term", type=int)
    s.add_argument("--strategy", default="residencial_larga",
                   choices=["residencial_larga", "habitaciones", "temporada", "estudiantes", "turistico"])
    s.add_argument("--horizon", type=int, default=10)
    s.add_argument("--target-yield", type=float)
    s.add_argument("--buyer", default="persona_fisica", choices=["persona_fisica", "sociedad"])
    s.add_argument("--types", nargs="*")
    s.add_argument("--update", action="store_true", help="actualizar fuentes antes de buscar")
    s.add_argument("--alerts", action="store_true")
    s.add_argument("--excel", action="store_true")
    s.add_argument("--csv", action="store_true")
    u = sub.add_parser("update", help="consultar fuentes")
    u.add_argument("--loop", action="store_true")
    u.add_argument("--max-price", type=float, help="búsqueda de vigilancia para alertas")
    sub.add_parser("sources")
    sub.add_parser("template")
    sub.add_parser("boe-links")
    sub.add_parser("backup")
    return p


def main(argv=None):
    a = build_parser().parse_args(argv)
    cfg = load_config()
    {"search": cmd_search, "update": cmd_update, "sources": cmd_sources, "template": cmd_template,
     "boe-links": cmd_boe_links, "backup": cmd_backup}[a.cmd](a, cfg)


if __name__ == "__main__":
    main(sys.argv[1:])
