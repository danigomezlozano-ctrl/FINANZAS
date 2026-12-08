"""Persistencia en SQLite (versión inicial, sin servidor).

El esquema es sencillo y portable a PostgreSQL: todas las columnas son tipos
estándar y los datos semiestructurados se guardan como JSON en texto.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable

from .models import Listing, now_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS listings (
    uid TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    external_id TEXT NOT NULL,
    operation TEXT,
    property_type TEXT,
    municipality TEXT,
    price REAL,
    url TEXT,
    content_hash TEXT,
    status TEXT DEFAULT 'activo',
    property_id TEXT,
    first_seen TEXT,
    last_seen TEXT,
    removed_at TEXT,
    data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_listings_prop ON listings(property_id);
CREATE INDEX IF NOT EXISTS ix_listings_muni ON listings(municipality, operation);

CREATE TABLE IF NOT EXISTS price_history (
    uid TEXT NOT NULL,
    price REAL,
    observed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_ph_uid ON price_history(uid);

CREATE TABLE IF NOT EXISTS listing_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    uid TEXT NOT NULL,
    property_id TEXT,
    event_type TEXT NOT NULL,
    old_value TEXT,
    new_value TEXT,
    at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_ev_uid ON listing_events(uid);

CREATE TABLE IF NOT EXISTS runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT,
    started_at TEXT,
    finished_at TEXT,
    params TEXT,
    coverage TEXT
);

CREATE TABLE IF NOT EXISTS source_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER,
    source TEXT,
    status TEXT,
    n_items INTEGER,
    n_errors INTEGER,
    message TEXT,
    at TEXT
);

CREATE TABLE IF NOT EXISTS analyses (
    run_id INTEGER,
    property_id TEXT,
    score REAL,
    data TEXT,
    PRIMARY KEY (run_id, property_id)
);

CREATE TABLE IF NOT EXISTS market_refs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    municipality TEXT,
    district TEXT,
    value REAL,
    unit TEXT,
    period TEXT,
    source TEXT,
    status TEXT,
    obtained_at TEXT,
    data TEXT
);
CREATE INDEX IF NOT EXISTS ix_mr ON market_refs(kind, municipality);

CREATE TABLE IF NOT EXISTS alerts_sent (
    key TEXT PRIMARY KEY,
    at TEXT,
    payload TEXT
);

CREATE TABLE IF NOT EXISTS cache (
    key TEXT PRIMARY KEY,
    value TEXT,
    at TEXT
);
"""


class Database:
    def __init__(self, path: str | Path):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL" if self.path != ":memory:" else "PRAGMA journal_mode=MEMORY")
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    @contextmanager
    def tx(self):
        try:
            yield self.conn
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    def close(self):
        self.conn.close()

    # ------------------------------------------------------------------ cache
    def cache_get(self, key: str) -> Any | None:
        row = self.conn.execute("SELECT value FROM cache WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else None

    def cache_set(self, key: str, value: Any) -> None:
        with self.tx() as c:
            c.execute("INSERT OR REPLACE INTO cache(key,value,at) VALUES(?,?,?)",
                      (key, json.dumps(value, ensure_ascii=False), now_iso()))

    # --------------------------------------------------------------- listings
    def get_listing_row(self, uid: str) -> sqlite3.Row | None:
        return self.conn.execute("SELECT * FROM listings WHERE uid=?", (uid,)).fetchone()

    def upsert_listing(self, lst: Listing, seen_at: str) -> None:
        data = json.dumps(lst.to_dict(), ensure_ascii=False, default=str)
        row = self.get_listing_row(lst.uid)
        with self.tx() as c:
            if row is None:
                c.execute(
                    "INSERT INTO listings(uid,source,external_id,operation,property_type,municipality,price,url,"
                    "content_hash,status,first_seen,last_seen,data) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (lst.uid, lst.source, lst.external_id, lst.operation, lst.property_type, lst.municipality,
                     lst.price, lst.url, lst.content_hash(), "activo", seen_at, seen_at, data))
            else:
                c.execute(
                    "UPDATE listings SET operation=?,property_type=?,municipality=?,price=?,url=?,content_hash=?,"
                    "status='activo',removed_at=NULL,last_seen=?,data=? WHERE uid=?",
                    (lst.operation, lst.property_type, lst.municipality, lst.price, lst.url, lst.content_hash(),
                     seen_at, data, lst.uid))

    def add_price(self, uid: str, price: float | None, at: str) -> None:
        with self.tx() as c:
            c.execute("INSERT INTO price_history(uid,price,observed_at) VALUES(?,?,?)", (uid, price, at))

    def price_history(self, uids: Iterable[str]) -> list[dict]:
        uids = list(uids)
        if not uids:
            return []
        q = ",".join("?" * len(uids))
        rows = self.conn.execute(
            f"SELECT uid, price, observed_at FROM price_history WHERE uid IN ({q}) ORDER BY observed_at", uids)
        return [dict(r) for r in rows]

    def add_event(self, uid: str, event_type: str, old=None, new=None, at: str | None = None,
                  property_id: str | None = None) -> None:
        with self.tx() as c:
            c.execute("INSERT INTO listing_events(uid,property_id,event_type,old_value,new_value,at) VALUES(?,?,?,?,?,?)",
                      (uid, property_id, event_type, None if old is None else str(old),
                       None if new is None else str(new), at or now_iso()))

    def events(self, uids: Iterable[str] | None = None, since: str | None = None) -> list[dict]:
        sql = "SELECT * FROM listing_events WHERE 1=1"
        args: list = []
        if uids is not None:
            uids = list(uids)
            if not uids:
                return []
            sql += f" AND uid IN ({','.join('?' * len(uids))})"
            args += uids
        if since:
            sql += " AND at >= ?"
            args.append(since)
        sql += " ORDER BY at"
        return [dict(r) for r in self.conn.execute(sql, args)]

    def mark_removed(self, uid: str, at: str) -> None:
        with self.tx() as c:
            c.execute("UPDATE listings SET status='retirado', removed_at=? WHERE uid=?", (at, uid))

    def set_property_ids(self, mapping: dict[str, str]) -> None:
        with self.tx() as c:
            c.executemany("UPDATE listings SET property_id=? WHERE uid=?", [(p, u) for u, p in mapping.items()])

    def all_listings(self, operation: str | None = None, source: str | None = None,
                     include_removed: bool = True) -> list[Listing]:
        sql = "SELECT data, status, first_seen, last_seen, removed_at, property_id FROM listings WHERE 1=1"
        args: list = []
        if operation:
            sql += " AND operation=?"
            args.append(operation)
        if source:
            sql += " AND source=?"
            args.append(source)
        if not include_removed:
            sql += " AND status='activo'"
        out = []
        for r in self.conn.execute(sql, args):
            lst = Listing.from_dict(json.loads(r["data"]))
            lst.raw = dict(lst.raw or {})
            lst.raw["_status"] = r["status"]
            lst.raw["_first_seen"] = r["first_seen"]
            lst.raw["_last_seen"] = r["last_seen"]
            lst.raw["_removed_at"] = r["removed_at"]
            lst.raw["_property_id"] = r["property_id"]
            out.append(lst)
        return out

    def listing_meta(self) -> dict[str, dict]:
        return {r["uid"]: dict(r) for r in self.conn.execute(
            "SELECT uid, source, status, first_seen, last_seen, removed_at, property_id, price, content_hash FROM listings")}

    # ------------------------------------------------------------------- runs
    def start_run(self, kind: str, params: dict) -> int:
        with self.tx() as c:
            cur = c.execute("INSERT INTO runs(kind,started_at,params) VALUES(?,?,?)",
                            (kind, now_iso(), json.dumps(params, ensure_ascii=False, default=str)))
            return int(cur.lastrowid)

    def finish_run(self, run_id: int, coverage: dict) -> None:
        with self.tx() as c:
            c.execute("UPDATE runs SET finished_at=?, coverage=? WHERE run_id=?",
                      (now_iso(), json.dumps(coverage, ensure_ascii=False, default=str), run_id))

    def log_source_run(self, run_id: int, source: str, status: str, n_items: int, n_errors: int, message: str) -> None:
        with self.tx() as c:
            c.execute("INSERT INTO source_runs(run_id,source,status,n_items,n_errors,message,at) VALUES(?,?,?,?,?,?,?)",
                      (run_id, source, status, n_items, n_errors, message, now_iso()))

    def last_runs(self, kind: str | None = None, limit: int = 20) -> list[dict]:
        sql = "SELECT * FROM runs"
        args: list = []
        if kind:
            sql += " WHERE kind=?"
            args.append(kind)
        sql += " ORDER BY run_id DESC LIMIT ?"
        args.append(limit)
        out = []
        for r in self.conn.execute(sql, args):
            d = dict(r)
            d["params"] = json.loads(d["params"]) if d["params"] else {}
            d["coverage"] = json.loads(d["coverage"]) if d["coverage"] else {}
            out.append(d)
        return out

    def save_analyses(self, run_id: int, analyses: list[dict]) -> None:
        with self.tx() as c:
            c.executemany("INSERT OR REPLACE INTO analyses(run_id,property_id,score,data) VALUES(?,?,?,?)",
                          [(run_id, a["property_id"], a.get("score", {}).get("total"),
                            json.dumps(a, ensure_ascii=False, default=str)) for a in analyses])

    def load_analyses(self, run_id: int) -> list[dict]:
        return [json.loads(r["data"]) for r in self.conn.execute(
            "SELECT data FROM analyses WHERE run_id=? ORDER BY score DESC", (run_id,))]

    def previous_analysis(self, property_id: str, before_run: int) -> dict | None:
        r = self.conn.execute("SELECT data FROM analyses WHERE property_id=? AND run_id<? ORDER BY run_id DESC LIMIT 1",
                              (property_id, before_run)).fetchone()
        return json.loads(r["data"]) if r else None

    # ------------------------------------------------------------ market refs
    def replace_market_refs(self, kind: str, rows: list[dict], source: str) -> None:
        with self.tx() as c:
            c.execute("DELETE FROM market_refs WHERE kind=? AND source=?", (kind, source))
            c.executemany(
                "INSERT INTO market_refs(kind,municipality,district,value,unit,period,source,status,obtained_at,data) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                [(kind, r.get("municipality"), r.get("district"), r.get("value"), r.get("unit"), r.get("period"),
                  source, r.get("status", "observado"), r.get("obtained_at", now_iso()),
                  json.dumps(r.get("data", {}), ensure_ascii=False)) for r in rows])

    def market_refs(self, kind: str | None = None, municipality: str | None = None) -> list[dict]:
        sql = "SELECT * FROM market_refs WHERE 1=1"
        args: list = []
        if kind:
            sql += " AND kind=?"
            args.append(kind)
        if municipality:
            sql += " AND lower(municipality)=lower(?)"
            args.append(municipality)
        out = []
        for r in self.conn.execute(sql, args):
            d = dict(r)
            d["data"] = json.loads(d["data"]) if d["data"] else {}
            out.append(d)
        return out

    # ----------------------------------------------------------------- alerts
    def alert_sent(self, key: str) -> bool:
        return self.conn.execute("SELECT 1 FROM alerts_sent WHERE key=?", (key,)).fetchone() is not None

    def record_alert(self, key: str, payload: dict) -> None:
        with self.tx() as c:
            c.execute("INSERT OR REPLACE INTO alerts_sent(key,at,payload) VALUES(?,?,?)",
                      (key, now_iso(), json.dumps(payload, ensure_ascii=False, default=str)))
