"""API REST (FastAPI). Arranque: uvicorn inmointel.api:app --port 8000"""
from __future__ import annotations

from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .analysis import table_row
from .models import SearchParams
from .pipeline import Engine
from .sources.registry import CATALOG

app = FastAPI(title="InmoIntel API", version="1.0")
_engine: Engine | None = None


def engine() -> Engine:
    global _engine
    if _engine is None:
        _engine = Engine()
    return _engine


class SearchIn(BaseModel):
    max_price: float = Field(..., gt=0, description="Único parámetro obligatorio")
    total_budget: Optional[float] = None
    center: Optional[str] = None
    radius_km: Optional[float] = None
    municipalities: list[str] = []
    postal_codes: list[str] = []
    max_drive_minutes: Optional[float] = None
    polygon: Optional[list[list[float]]] = None
    equity: Optional[float] = None
    ltv: Optional[float] = None
    interest_rate: Optional[float] = None
    term_years: Optional[int] = None
    strategy: str = "residencial_larga"
    horizon_years: int = 10
    target_yield: Optional[float] = None
    buyer: str = "persona_fisica"
    property_types: list[str] = []


@app.get("/health")
def health():
    return {"ok": True}


@app.post("/update")
def update():
    u = engine().update()
    return {k: v for k, v in u.items() if k != "events"} | {"n_events": len(u["events"])}


@app.post("/search")
def search(body: SearchIn, full: bool = False):
    res = engine().search(SearchParams(**body.model_dump()))
    items = res["analyses"] if full else [table_row(a) for a in res["analyses"]]
    return {"run_id": res["run_id"], "n": len(items), "results": items, "coverage": res["coverage"]}


@app.get("/runs/{run_id}/properties/{property_id}")
def property_detail(run_id: int, property_id: str):
    for a in engine().db.load_analyses(run_id):
        if a["property_id"] == property_id:
            return a
    raise HTTPException(404, "No encontrado")


@app.get("/municipalities")
def municipalities():
    return engine().municipalities()


@app.get("/sources")
def sources():
    return CATALOG
