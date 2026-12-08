"""Alertas por Telegram y correo electrónico.

Credenciales (solo en .env / variables de entorno):
  TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
  SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASSWORD, ALERT_EMAIL_TO
Cada alerta se envía una sola vez (registro en la tabla alerts_sent).
"""
from __future__ import annotations

import smtplib
from email.mime.text import MIMEText

import requests

from .config import secret
from .logging_setup import get_logger

log = get_logger("alerts")


def build_alerts(analyses: list[dict], events: list[dict], cfg: dict, params, db, run_id: int,
                 boe_notices: list[dict] | None = None) -> list[dict]:
    rules = cfg["alerts"]["rules"]
    by_uid = {a["property_id"]: a for a in analyses}
    uid_to_pid = {}
    for a in analyses:
        for l in a.get("_uids", []):
            uid_to_pid[l] = a["property_id"]
    out = []
    for e in events:
        pid = uid_to_pid.get(e["uid"])
        a = by_uid.get(pid)
        if a is None or (a.get("scope") or {}).get("inside") is False:
            continue
        if e["type"] == "nuevo" and rules.get("new_in_budget"):
            out.append({"key": f"nuevo:{pid}", "kind": "Nuevo inmueble dentro del presupuesto", "a": a})
        if e["type"] == "nuevo" and a.get("operation") == "subasta" and rules.get("new_auction"):
            out.append({"key": f"subasta:{pid}", "kind": "Nueva subasta", "a": a})
        if e["type"] == "bajada_precio" and e.get("old"):
            drop = 1 - float(e["new"]) / float(e["old"])
            if drop >= rules.get("price_drop_pct", 0.03):
                out.append({"key": f"bajada:{pid}:{e['new']}", "kind": f"Bajada de precio {drop:.1%}", "a": a})
    for a in analyses:
        sc = (a.get("score") or {}).get("total")
        if sc is not None and sc >= rules.get("high_score", 101) and (a.get("scope") or {}).get("inside") is not False:
            out.append({"key": f"score:{a['property_id']}", "kind": f"Oportunidad destacada (puntuación {sc:.0f})", "a": a})
        prev = db.previous_analysis(a["property_id"], run_id) if db is not None else None
        ny = (((a.get("financials") or {}).get("indicators")) or {}).get("net_yield_pre_tax")
        py = (((prev or {}).get("financials") or {}).get("indicators") or {}).get("net_yield_pre_tax") if prev else None
        if ny is not None and py is not None and ny - py >= rules.get("yield_increase_pp", 0.005):
            out.append({"key": f"yield:{a['property_id']}:{ny:.3f}", "kind": f"Sube la rentabilidad estimada ({py:.1%} → {ny:.1%})", "a": a})
    for n in boe_notices or []:
        if rules.get("new_auction"):
            out.append({"key": f"boe:{n['id']}", "kind": f"Nuevo anuncio de subasta judicial ({n['court_town']})",
                        "text": f"{n.get('sub_id') or n['id']} – {n.get('portal_url') or n['url']}"})
    return out


def format_alert(al: dict) -> str:
    if "text" in al:
        return f"🔔 {al['kind']}\n{al['text']}"
    a = al["a"]
    ind = ((a.get("financials") or {}).get("indicators")) or {}
    rent = ((a.get("rent") or {}).get("monthly") or {}).get("central")
    lines = [f"🏠 {al['kind']}", f"{a.get('title','')[:80]}", f"{a.get('municipality')} · {a.get('property_type')}"]
    if a.get("price"):
        lines.append(f"Precio: {a['price']:,.0f} €")
    if rent:
        lines.append(f"Alquiler estimado: {rent:,.0f} €/mes (confianza {a['rent'].get('confidence')})")
    if ind.get("net_yield_pre_tax") is not None:
        lines.append(f"Rentab. neta: {ind['net_yield_pre_tax']:.1%} · CF: {ind['cash_flow_monthly_post_tax']:,.0f} €/mes")
    if a.get("risks"):
        lines.append("Riesgos: " + "; ".join(a["risks"][:3]))
    if a.get("links"):
        lines.append(a["links"][0][1])
    return "\n".join(lines)


def send_telegram(text: str) -> bool:
    tok, chat = secret("TELEGRAM_BOT_TOKEN"), secret("TELEGRAM_CHAT_ID")
    if not (tok and chat):
        return False
    try:
        r = requests.post(f"https://api.telegram.org/bot{tok}/sendMessage",
                          data={"chat_id": chat, "text": text[:4000], "disable_web_page_preview": "true"}, timeout=20)
        return r.ok
    except Exception as e:
        log.warning("Telegram: %s", e)
        return False


def send_email(subject: str, text: str) -> bool:
    host, to = secret("SMTP_HOST"), secret("ALERT_EMAIL_TO")
    if not (host and to):
        return False
    try:
        msg = MIMEText(text, "plain", "utf-8")
        msg["Subject"] = subject
        msg["From"] = secret("SMTP_USER") or to
        msg["To"] = to
        with smtplib.SMTP(host, int(secret("SMTP_PORT") or 587), timeout=30) as s:
            s.starttls()
            if secret("SMTP_USER"):
                s.login(secret("SMTP_USER"), secret("SMTP_PASSWORD") or "")
            s.send_message(msg)
        return True
    except Exception as e:
        log.warning("Email: %s", e)
        return False


def dispatch(alerts: list[dict], cfg: dict, db, dry_run: bool = False) -> list[dict]:
    sent = []
    channels = cfg["alerts"].get("channels", [])
    for al in alerts:
        if db.alert_sent(al["key"]):
            continue
        text = format_alert(al)
        ok = False
        if not dry_run and cfg["alerts"].get("enabled"):
            if "telegram" in channels:
                ok = send_telegram(text) or ok
            if "email" in channels:
                ok = send_email(f"InmoIntel: {al['kind']}", text) or ok
        if ok:
            db.record_alert(al["key"], {"kind": al["kind"]})
        sent.append({"key": al["key"], "kind": al["kind"], "text": text, "delivered": ok})
    return sent
