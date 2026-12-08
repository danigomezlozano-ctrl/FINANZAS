"""Exportación a Excel/CSV y copias de seguridad."""
from __future__ import annotations

import shutil
import sqlite3
from datetime import datetime
from pathlib import Path

import pandas as pd

from .analysis import table_row
from .config import resolve_path


def analyses_frames(analyses: list[dict], coverage: dict | None = None) -> dict[str, pd.DataFrame]:
    main = pd.DataFrame([table_row(a) for a in analyses])
    fin_rows, sens_rows, comp_rows, hist_rows = [], [], [], []
    for a in analyses:
        fin = a.get("financials") or {}
        ind = fin.get("indicators") or {}
        if fin:
            row = {"property_id": a["property_id"], "Inmueble": a.get("title"), "Precio supuesto": a.get("acquisition_price_assumed"),
                   "Base precio": a.get("acquisition_price_basis"), "Inversión total": fin.get("total_investment"),
                   "Capital propio": fin.get("equity"), "Préstamo": fin.get("loan"), "Cuota mensual": fin.get("monthly_payment")}
            row.update({f"Coste: {k}": v for k, v in fin["acquisition"]["items"].items()})
            row.update(ind)
            for h, p in fin.get("projections", {}).items():
                row[f"Patrimonio neto año {h}"] = p["net_worth"]
                row[f"Rentab. total año {h}"] = p["total_return_pct"]
            fin_rows.append(row)
        for s in a.get("sensitivity") or []:
            sens_rows.append({"property_id": a["property_id"], **s})
        for c in (a.get("rent") or {}).get("comparables") or []:
            comp_rows.append({"property_id": a["property_id"], "tipo": "alquiler", **c})
        for c in (a.get("value") or {}).get("comparables") or []:
            comp_rows.append({"property_id": a["property_id"], "tipo": "venta", **c})
        for h in a.get("price_history") or []:
            hist_rows.append({"property_id": a["property_id"], **h})
    frames = {"Oportunidades": main, "Modelo financiero": pd.DataFrame(fin_rows), "Sensibilidad": pd.DataFrame(sens_rows),
              "Comparables": pd.DataFrame(comp_rows), "Historial precios": pd.DataFrame(hist_rows)}
    if coverage:
        frames["Cobertura"] = pd.DataFrame([{"concepto": k, "valor": str(v)} for k, v in coverage.items() if k != "sources"])
        frames["Fuentes"] = pd.DataFrame(coverage.get("sources", []))
    return frames


def export_excel(analyses: list[dict], path: str | Path, coverage: dict | None = None) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(path, engine="openpyxl") as xw:
        for name, df in analyses_frames(analyses, coverage).items():
            df.to_excel(xw, sheet_name=name[:31], index=False)
    return path


def export_csv(analyses: list[dict], path: str | Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([table_row(a) for a in analyses]).to_csv(path, index=False, encoding="utf-8-sig")
    return path


def backup(cfg: dict) -> Path | None:
    db_path = resolve_path(cfg["general"]["database"])
    if not db_path.exists():
        return None
    bdir = resolve_path(cfg["general"]["backup_dir"])
    bdir.mkdir(parents=True, exist_ok=True)
    dest = bdir / f"inmointel_{datetime.now().strftime('%Y%m%d_%H%M%S')}.sqlite"
    src = sqlite3.connect(db_path)
    dst = sqlite3.connect(dest)
    with dst:
        src.backup(dst)   # copia consistente aunque la base esté en uso
    src.close()
    dst.close()
    keep = int(cfg["general"].get("backups_to_keep", 14))
    olds = sorted(bdir.glob("inmointel_*.sqlite"))
    for old in olds[:-keep]:
        old.unlink(missing_ok=True)
    return dest


def restore(cfg: dict, backup_file: str | Path) -> Path:
    db_path = resolve_path(cfg["general"]["database"])
    shutil.copy2(backup_file, db_path)
    return db_path
