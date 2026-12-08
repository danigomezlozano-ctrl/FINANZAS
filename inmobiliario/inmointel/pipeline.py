"""Orquestación: adquisición -> normalización -> histórico -> deduplicación
-> valoración -> modelo financiero -> puntuación -> alertas -> cobertura."""
from __future__ import annotations

from datetime import datetime, timezone

from . import alerts as alerts_mod
from .analysis import analyze, municipality_summary
from .config import load_config, resolve_path
from .db import Database
from .dedup import cluster
from .geo import Geo, norm
from .history import ingest
from .logging_setup import get_logger, setup_logging
from .models import Listing, SearchParams, now_iso
from .normalize import normalize_listing, validate_listing
from .sources import LISTING_SOURCES, REFERENCE_SOURCES
from .sources.catastro import Catastro
from .sources.registry import CATALOG
from .valuation import leave_one_out

log = get_logger("pipeline")

REFERENCE_KINDS = ("population", "income_household", "income_person", "rent_index", "tourist_share",
                   "rent_effective_m2", "sale_effective_m2", "sale_appraisal_m2", "rent_assumed_m2",
                   "unemployment", "flood_risk", "infrastructure", "boe_edicto")


class Engine:
    def __init__(self, cfg: dict | None = None, db_path: str | None = None):
        self.cfg = cfg or load_config()
        setup_logging(self.cfg)
        self.db = Database(db_path or resolve_path(self.cfg["general"]["database"]))
        self.geo = Geo(self.cfg, self.db)
        self.last_update: dict = {}

    # ------------------------------------------------------------ adquisición
    def update(self, params: SearchParams | None = None, sources: list[str] | None = None,
               references: bool = True, enrich_catastro: bool = True, extra_sources: list | None = None,
               geocode: bool = True) -> dict:
        """Consulta las fuentes activas e incorpora los anuncios al histórico."""
        params = params or SearchParams(max_price=10**9)
        run_id = self.db.start_run("update", params.to_dict())
        seen_at = now_iso()
        src_cfg = self.cfg["sources"]
        reports, listings, complete = [], [], set()
        instances = []
        for key, cls in LISTING_SOURCES.items():
            if sources and key not in sources:
                continue
            if not src_cfg.get(key, {}).get("enabled", True):
                reports.append({"source": key, "status": "desactivada", "n_items": 0, "errors": [], "message": ""})
                continue
            instances.append(cls(self.cfg, self.db, self.geo))
        instances += list(extra_sources or [])
        for src in instances:
            try:
                res = src.fetch(params)
            except Exception as e:  # una fuente caída no detiene el resto
                log.exception("Fuente %s", src.name)
                reports.append({"source": src.name, "label": src.label, "mode": src.mode, "status": "error",
                                "n_items": 0, "errors": [str(e)], "message": ""})
                self.db.log_source_run(run_id, src.name, "error", 0, 1, str(e))
                continue
            for l in res.listings:
                normalize_listing(l, self.geo)
                if l.municipality and self.geo.find(l.municipality) is None and geocode:
                    self.geo.ensure(l.municipality, l.province)
            listings.extend(res.listings)
            if getattr(src, "full_snapshot", False) and res.status == "ok":
                complete.add(src.name)
            reports.append({"source": src.name, "label": src.label, "mode": src.mode, "status": res.status,
                            "n_items": len(res.listings), "errors": res.errors[:20], "message": res.message})
            self.db.log_source_run(run_id, src.name, res.status, len(res.listings), res.n_errors, res.message)
        if enrich_catastro and src_cfg.get("catastro", {}).get("enabled", True):
            cat = Catastro(self.cfg, self.db)
            for l in listings:
                if l.cadastral_ref:
                    try:
                        cat.enrich(l)
                    except Exception as e:
                        log.warning("Catastro %s: %s", l.uid, e)
        events = ingest(self.db, listings, seen_at, complete)
        ref_reports, boe_notices = [], []
        if references:
            for key, cls in REFERENCE_SOURCES.items():
                cfg_key = {"boe_open_data": "boe_open_data", "ine": "ine"}.get(key, key)
                if not src_cfg.get(cfg_key, {}).get("enabled", True):
                    continue
                if key == "ine" and self._fresh("population", days=30):
                    ref_reports.append({"source": "ine", "status": "en caché", "n_items": 0, "errors": [],
                                        "message": "indicadores INE descargados hace menos de 30 días"})
                    continue
                try:
                    res = cls(self.cfg, self.db, self.geo).fetch(params)
                    if key == "boe_open_data":
                        boe_notices = getattr(res, "raw_notices", [])
                    ref_reports.append({"source": res.source, "label": cls.label, "mode": cls.mode, "status": res.status,
                                        "n_items": res.n_raw, "errors": res.errors[:20], "message": res.message})
                    self.db.log_source_run(run_id, res.source, res.status, res.n_raw, res.n_errors, res.message)
                except Exception as e:
                    log.exception("Referencia %s", key)
                    ref_reports.append({"source": key, "status": "error", "n_items": 0, "errors": [str(e)], "message": ""})
        # Deduplicación sobre todo el histórico
        all_l = self.db.all_listings()
        mapping = cluster([l for l in all_l if l.operation in ("venta", "subasta")])
        mapping.update(cluster([l for l in all_l if l.operation == "alquiler"]))
        self.db.set_property_ids(mapping)
        summary = {"run_id": run_id, "at": seen_at, "sources": reports, "references": ref_reports, "events": events,
                   "n_listings_fetched": len(listings), "boe_notices": boe_notices,
                   "incomplete": sum(1 for l in listings if validate_listing(l))}
        self.db.finish_run(run_id, {k: v for k, v in summary.items() if k != "events"} | {"n_events": len(events)})
        self.last_update = summary
        return summary

    def _fresh(self, kind: str, days: int) -> bool:
        rows = self.db.market_refs(kind)
        if not rows:
            return False
        try:
            t = max(datetime.fromisoformat(r["obtained_at"]) for r in rows)
            return (datetime.now(timezone.utc) - t).days < days
        except Exception:
            return False

    # ---------------------------------------------------------------- análisis
    def refs(self) -> dict:
        return {k: self.db.market_refs(k) for k in REFERENCE_KINDS}

    def search(self, params: SearchParams, include_removed: bool = False, include_concluded: bool = False,
               mc_iterations: int = 400, send_alerts: bool = False, events: list | None = None) -> dict:
        run_id = self.db.start_run("search", params.to_dict())
        all_l = self.db.all_listings()
        rentals = [l for l in all_l if l.operation == "alquiler"]
        sales = [l for l in all_l if l.operation == "venta"]
        candidates = [l for l in all_l if l.operation in ("venta", "subasta")]
        groups: dict[str, list[Listing]] = {}
        for l in candidates:
            groups.setdefault(l.raw.get("_property_id") or l.uid, []).append(l)
        ctx = {"cfg": self.cfg, "params": params, "geo": self.geo, "rentals": rentals, "sales": sales,
               "refs": self.refs(), "muni_cache": {}, "db": self.db, "mc_iterations": mc_iterations}
        analyses, excluded = [], {"precio": 0, "ambito": 0, "tipologia": 0, "retirado": 0, "subasta_concluida": 0}
        today = datetime.now(timezone.utc).date().isoformat()
        for pid, group in groups.items():
            active = [l for l in group if l.raw.get("_status", "activo") == "activo"]
            if not active and not include_removed:
                excluded["retirado"] += 1
                continue
            g = active or group
            fin = max((str(l.auction.get("fecha_fin") or "")[:10] for l in g), default="")
            if g[0].operation == "subasta" and fin and fin < today and not include_concluded:
                excluded["subasta_concluida"] += 1
                continue
            if params.property_types and not any(l.property_type in params.property_types for l in g):
                excluded["tipologia"] += 1
                continue
            if not params.include_auctions and g[0].operation == "subasta":
                excluded["tipologia"] += 1
                continue
            # filtros obligatorios baratos antes del análisis completo
            from .analysis import entry_price, _subject
            from .dedup import merge_group
            subj = _subject(g, merge_group(g))
            ep = entry_price(subj)
            if ep is not None and ep > params.max_price:
                excluded["precio"] += 1
                continue
            if self.geo.scope_check(subj, params)["inside"] is False:
                excluded["ambito"] += 1
                continue
            try:
                a = analyze(g, ctx)
            except Exception as e:
                log.exception("Análisis %s", pid)
                a = {"property_id": pid, "title": subj.title or subj.description[:80], "municipality": subj.municipality,
                     "operation": subj.operation, "property_type": subj.property_type, "price": subj.price,
                     "links": [(l.source, l.url) for l in g], "sources": sorted({l.source for l in g}),
                     "risks": [f"Error de análisis: {e}"], "score": {"total": None, "status": "error"},
                     "confidence": "insuficiente", "scope": {"inside": None}}
            a["_uids"] = [l.uid for l in g]
            analyses.append(a)
        analyses.sort(key=lambda a: (a.get("score") or {}).get("total") if (a.get("score") or {}).get("total") is not None else -1,
                      reverse=True)
        coverage = self.coverage(analyses, excluded, all_l, params)
        self.db.save_analyses(run_id, analyses)
        self.db.finish_run(run_id, coverage)
        sent = []
        if send_alerts or self.cfg["alerts"].get("enabled"):
            ev = events if events is not None else (self.last_update.get("events") or [])
            al = alerts_mod.build_alerts(analyses, ev, self.cfg, params, self.db, run_id,
                                         self.last_update.get("boe_notices"))
            sent = alerts_mod.dispatch(al, self.cfg, self.db, dry_run=not self.cfg["alerts"].get("enabled"))
        return {"run_id": run_id, "analyses": analyses, "coverage": coverage, "alerts": sent}

    def municipalities(self, names: list[str] | None = None) -> list[dict]:
        all_l = self.db.all_listings()
        rentals = [l for l in all_l if l.operation == "alquiler"]
        sales = [l for l in all_l if l.operation == "venta"]
        names = names or [m.name for m in self.geo.municipalities.values()]
        refs = self.refs()
        return [municipality_summary(n, refs, sales, rentals, self.geo, self.cfg) for n in names]

    # ---------------------------------------------------------------- cobertura
    def coverage(self, analyses: list[dict], excluded: dict, all_l: list[Listing], params: SearchParams) -> dict:
        last = self.db.last_runs("update", 1)
        upd = last[0]["coverage"] if last else {}
        srcs = (upd.get("sources") or []) + (upd.get("references") or [])
        n_listings = sum(1 for l in all_l if l.operation in ("venta", "subasta"))
        n_props = len({l.raw.get("_property_id") or l.uid for l in all_l if l.operation in ("venta", "subasta")})
        automatic = {r["source"] for r in srcs if r.get("status") in ("ok", "parcial", "en caché")}
        not_integrated = [{"fuente": c["nombre"], "modo": c["modo"], "motivo": c["integracion"]}
                          for c in CATALOG if c["modo"] != "automatica"]
        rentals = [l for l in all_l if l.operation == "alquiler"]
        sales = [l for l in all_l if l.operation == "venta"]
        return {
            "fecha_actualizacion_fuentes": last[0]["finished_at"] if last else None,
            "fecha_analisis": now_iso(),
            "sources": srcs,
            "fuentes_con_datos": sorted(automatic),
            "fuentes_no_automaticas": not_integrated,
            "anuncios_venta_subasta_en_historico": n_listings,
            "inmuebles_unicos": n_props,
            "duplicados_detectados": n_listings - n_props,
            "anuncios_alquiler_en_historico": len(rentals),
            "resultados_mostrados": len(analyses),
            "excluidos_por_parametros_obligatorios": excluded,
            "ubicacion_no_verificada": sum(1 for a in analyses if (a.get("scope") or {}).get("inside") is None),
            "datos_incompletos": sum(1 for a in analyses if a.get("validation_warnings")),
            "puntuacion_no_calculable": sum(1 for a in analyses if (a.get("score") or {}).get("total") is None),
            "errores_adquisicion": sum(len(r.get("errors") or []) for r in srcs),
            "validacion_alquiler_loo": leave_one_out(rentals, self.cfg, self.geo),
            "validacion_venta_loo": leave_one_out(sales, self.cfg, self.geo),
            "advertencia": ("La búsqueda solo cubre las fuentes con datos indicadas. Los portales y comercializadores sin "
                            "integración automática solo se incluyen si se han importado sus anuncios. "
                            "No se ha rastreado la totalidad del mercado."),
        }
