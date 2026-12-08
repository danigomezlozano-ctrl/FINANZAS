"""Panel de InmoIntel. Arranque:  streamlit run app/streamlit_app.py"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import pandas as pd  # noqa: E402
import plotly.graph_objects as go  # noqa: E402
import streamlit as st  # noqa: E402

import viz  # noqa: E402
from inmointel.analysis import STRATEGY_LABELS, table_row  # noqa: E402
from inmointel.config import load_config, resolve_path, save_local_overrides  # noqa: E402
from inmointel.export import analyses_frames, backup, export_excel  # noqa: E402
from inmointel.models import SearchParams  # noqa: E402
from inmointel.pipeline import Engine  # noqa: E402
from inmointel.sources.registry import CATALOG, search_links  # noqa: E402

st.set_page_config(page_title="InmoIntel · Toledo", layout="wide", page_icon="🏠")


@st.cache_resource
def get_engine() -> Engine:
    return Engine(load_config())


eng = get_engine()
cfg = eng.cfg


def eur(v, d=0):
    return "—" if v is None else f"{v:,.{d}f} €".replace(",", "X").replace(".", ",").replace("X", ".")


def pct(v, d=1):
    return "—" if v is None else f"{v * 100:.{d}f} %".replace(".", ",")


def num(v, d=0):
    return "—" if v is None else f"{v:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")


# ============================================================== barra lateral
with st.sidebar:
    st.header("🔎 Parámetros de búsqueda")
    max_price = st.number_input("Precio máximo de adquisición (€) *", min_value=1000, value=100000, step=5000)
    with st.expander("Ámbito geográfico", expanded=False):
        munis = sorted(m.name for m in eng.geo.municipalities.values())
        center = st.selectbox("Centro", munis, index=munis.index(cfg["geo"]["default_center"]) if cfg["geo"]["default_center"] in munis else 0)
        use_radius = st.checkbox("Radio kilométrico", value=True)
        radius = st.slider("Radio (km)", 1, 150, int(cfg["geo"]["default_radius_km"])) if use_radius else None
        sel_munis = st.multiselect("Solo estos municipios (opcional)", munis)
        cps = st.text_input("Códigos postales (separados por comas)")
        drive = st.number_input("Máx. minutos por carretera (0 = sin límite)", 0, 240, 0)
        poly_txt = st.text_area("Área personalizada: polígono lon,lat;lon,lat;... (opcional)")
    with st.expander("Financiación y estrategia", expanded=False):
        budget = st.number_input("Presupuesto total disponible (€, 0 = no indicado)", 0, 10_000_000, 0, step=5000)
        equity = st.number_input("Capital propio disponible (€, 0 = no indicado)", 0, 10_000_000, 0, step=5000)
        ltv = st.slider("Porcentaje financiado", 0, 90, int(cfg["financing"]["ltv"] * 100)) / 100
        rate = st.number_input("Tipo de interés hipotecario (%)", 0.0, 15.0, cfg["financing"]["interest_rate"] * 100, 0.1) / 100
        term = st.number_input("Plazo (años)", 5, 40, cfg["financing"]["term_years"])
        strategy = st.selectbox("Estrategia de explotación", list(STRATEGY_LABELS), format_func=STRATEGY_LABELS.get)
        horizon = st.selectbox("Horizonte temporal (años)", [1, 5, 10, 15, 20], index=2)
        target = st.number_input("Rentabilidad neta objetivo (%, 0 = no indicada)", 0.0, 30.0, 0.0, 0.5) / 100
        buyer = st.radio("Adquisición como", ["persona_fisica", "sociedad"],
                         format_func=lambda x: "Persona física" if x == "persona_fisica" else "Sociedad mercantil")
    with st.expander("Tipologías (vacío = todas)"):
        types = st.multiselect("Tipos", ["piso", "casa", "chalet", "local", "garaje", "trastero", "solar", "nave", "edificio", "otros"])
    col_a, col_b = st.columns(2)
    do_update = col_a.button("⟳ Actualizar fuentes", use_container_width=True)
    do_search = col_b.button("Buscar", type="primary", use_container_width=True)

    poly = None
    if poly_txt.strip():
        try:
            poly = [[float(x) for x in p.split(",")] for p in poly_txt.strip().split(";") if p.strip()]
        except ValueError:
            st.error("Polígono con formato incorrecto")
    params = SearchParams(
        max_price=float(max_price), total_budget=budget or None, center=center, radius_km=radius,
        municipalities=sel_munis, postal_codes=[c.strip() for c in cps.split(",") if c.strip()],
        max_drive_minutes=drive or None, polygon=poly, equity=equity or None, ltv=ltv, interest_rate=rate,
        term_years=int(term), strategy=strategy, horizon_years=int(horizon), target_yield=target or None,
        buyer=buyer, property_types=types)

if do_update:
    with st.spinner("Consultando fuentes (puede tardar unos minutos)…"):
        st.session_state["update"] = eng.update(params)
    st.sidebar.success("Fuentes actualizadas")
if do_search or (do_update and "result" in st.session_state):
    with st.spinner("Analizando inmuebles…"):
        st.session_state["result"] = eng.search(params)
        st.session_state["params"] = params

st.title("🏠 InmoIntel · Inteligencia inmobiliaria Toledo y alrededores")
st.caption("El programa analiza, cuantifica y presenta. No decide qué inmuebles merecen estudio: ningún inmueble se "
           "descarta por su estado, ocupación, riesgo o rentabilidad.")

res = st.session_state.get("result")
tabs = st.tabs(["📋 Resultados", "📄 Ficha", "🗺️ Mapas", "🏘️ Municipios", "📈 Mercado", "🧾 Cobertura",
                "📥 Importar datos", "⚙️ Configuración"])

# ============================================================== resultados
with tabs[0]:
    if not res:
        st.info("Indique el precio máximo y pulse **Buscar**. Si es la primera vez, pulse antes **Actualizar fuentes** "
                "y/o importe anuncios en la pestaña *Importar datos*.")
    else:
        an = res["analyses"]
        df = pd.DataFrame([table_row(a) for a in an])
        cov = res["coverage"]
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Inmuebles", len(df))
        c2.metric("Con rentabilidad calculable", int(df["Rentabilidad neta"].notna().sum()) if len(df) else 0)
        c3.metric("Subastas", int((df["Operación"] == "subasta").sum()) if len(df) else 0)
        c4.metric("Ubicación no verificada", cov.get("ubicacion_no_verificada", 0))
        c5.metric("Duplicados fusionados", cov.get("duplicados_detectados", 0))
        st.warning(cov["advertencia"])
        if len(df):
            with st.expander("Filtros voluntarios (no alteran el análisis; el listado íntegro siempre es recuperable)"):
                f1, f2, f3, f4 = st.columns(4)
                fm = f1.multiselect("Municipio", sorted(df["Municipio"].dropna().unique()), key="f_m")
                ft = f2.multiselect("Tipo", sorted(df["Tipo"].dropna().unique()), key="f_t")
                fo = f3.multiselect("Operación", sorted(df["Operación"].dropna().unique()), key="f_o")
                fy = f4.number_input("Rentab. neta mínima (%)", -50.0, 50.0, -50.0, key="f_y")
                hide_nc = st.checkbox("Ocultar puntuación no calculable", key="f_nc")
                if st.button("↺ Restablecer listado íntegro"):
                    for k in ("f_m", "f_t", "f_o", "f_y", "f_nc"):
                        st.session_state.pop(k, None)
                    st.rerun()
            view = df.copy()
            if fm:
                view = view[view["Municipio"].isin(fm)]
            if ft:
                view = view[view["Tipo"].isin(ft)]
            if fo:
                view = view[view["Operación"].isin(fo)]
            if fy > -50:
                view = view[view["Rentabilidad neta"].fillna(-1) >= fy / 100]
            if hide_nc:
                view = view[view["Puntuación"].notna()]
            st.caption(f"Mostrando {len(view)} de {len(df)} inmuebles" + (" (filtrado)" if len(view) < len(df) else " (listado íntegro)"))
            rank = st.radio("Clasificación", ["Puntuación global", "Mayor rentabilidad", "Mayor flujo de caja", "Mayor descuento",
                                              "Menor inversión inicial", "Menor riesgo", "Mayor potencial de revalorización"],
                            horizontal=True)
            comp = {a["property_id"]: (a.get("score") or {}).get("components", {}) for a in an}
            view["_riesgo"] = view["property_id"].map(lambda p: comp.get(p, {}).get("riesgo"))
            view["_reval"] = view["property_id"].map(lambda p: comp.get(p, {}).get("revalorizacion"))
            key, asc = {"Puntuación global": ("Puntuación", False), "Mayor rentabilidad": ("Rentabilidad neta", False),
                        "Mayor flujo de caja": ("Cash flow mensual", False), "Mayor descuento": ("Descuento ajustado", False),
                        "Menor inversión inicial": ("Inversión total", True), "Menor riesgo": ("_riesgo", False),
                        "Mayor potencial de revalorización": ("_reval", False)}[rank]
            view = view.sort_values(key, ascending=asc, na_position="last")
            show = view.drop(columns=["lat", "lon", "_riesgo", "_reval"])
            st.dataframe(
                show, use_container_width=True, hide_index=True, height=520,
                column_config={
                    "Enlace original": st.column_config.LinkColumn("Enlace original", display_text="abrir"),
                    "Precio anunciado": st.column_config.NumberColumn(format="%.0f €"),
                    "Precio entrada (subasta)": st.column_config.NumberColumn(format="%.0f €"),
                    "Precio m²": st.column_config.NumberColumn(format="%.0f €"),
                    "Valor mercado estimado": st.column_config.NumberColumn(format="%.0f €"),
                    "Coste reforma": st.column_config.NumberColumn(format="%.0f €"),
                    "Inversión total": st.column_config.NumberColumn(format="%.0f €"),
                    "Alquiler mensual estimado": st.column_config.NumberColumn(format="%.0f €"),
                    "Cash flow mensual": st.column_config.NumberColumn(format="%.0f €"),
                    "Descuento estimado": st.column_config.NumberColumn(format="percent"),
                    "Descuento ajustado": st.column_config.NumberColumn(format="percent"),
                    "Rentabilidad bruta": st.column_config.NumberColumn(format="percent"),
                    "Rentabilidad neta": st.column_config.NumberColumn(format="percent"),
                    "Rentabilidad neta desp. impuestos": st.column_config.NumberColumn(format="percent"),
                    "TIR": st.column_config.NumberColumn(format="percent"),
                    "Puntuación": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f"),
                })
            stamp = datetime.now().strftime("%Y%m%d_%H%M")
            d1, d2 = st.columns(2)
            d1.download_button("⬇ CSV (listado mostrado)", show.to_csv(index=False).encode("utf-8-sig"),
                               f"inmointel_{stamp}.csv", "text/csv")
            xls = export_excel(an, resolve_path(cfg["general"]["export_dir"]) / f"inmointel_{stamp}.xlsx", cov)
            d2.download_button("⬇ Excel completo (todas las hojas)", xls.read_bytes(), xls.name)
            valid = view[view["Rentabilidad neta"].notna()].head(25)
            if len(valid):
                st.plotly_chart(viz.bar_single(valid["Inmueble"].str[:40] + " · " + valid["Municipio"].astype(str),
                                               valid["Rentabilidad neta"], "Rentabilidad neta estimada (antes de impuestos)",
                                               horizontal=True, fmt=".1%", hover="%{y}<br>%{x:.2%}<extra></extra>",
                                               height=max(300, 24 * len(valid) + 80)).update_yaxes(autorange="reversed"),
                                use_container_width=True)

# ============================================================== ficha
with tabs[1]:
    if not res or not res["analyses"]:
        st.info("Realice una búsqueda para consultar las fichas.")
    else:
        an = {a["property_id"]: a for a in res["analyses"]}
        labels = {pid: f"{(a.get('score') or {}).get('total') or 'n/c'} · {a.get('municipality')} · {a.get('title','')[:60]} · "
                       f"{eur(a.get('price') or a.get('entry_price'))}" for pid, a in an.items()}
        pid = st.selectbox("Inmueble", list(labels), format_func=labels.get)
        a = an[pid]
        fin = a.get("financials") or {}
        ind = fin.get("indicators") or {}
        st.subheader(a.get("title") or a.get("property_id"))
        st.caption(f"{a.get('municipality')} · {a.get('property_type')} · {a.get('operation')} · Fuentes: {', '.join(a.get('sources') or [])}")
        for src, url in a.get("links") or []:
            st.markdown(f"- [{src}]({url})")
        if a.get("model_notes"):
            for n in a["model_notes"]:
                st.info(n)
        m = st.columns(6)
        m[0].metric("Precio", eur(a.get("price") or a.get("acquisition_price_assumed")))
        m[1].metric("Alquiler central", eur(((a.get("rent") or {}).get("monthly") or {}).get("central")) + "/mes")
        m[2].metric("Rentab. neta", pct(ind.get("net_yield_pre_tax")))
        m[3].metric("Cash flow", eur(ind.get("cash_flow_monthly_post_tax")) + "/mes")
        m[4].metric("TIR", pct(ind.get("irr")))
        sc = a.get("score") or {}
        m[5].metric("Puntuación", num(sc.get("total")) if sc.get("total") is not None else "n/c", sc.get("status"))
        if a.get("budget_notes"):
            st.warning(" · ".join(a["budget_notes"]))
        t = st.tabs(["Identificación", "Alquiler", "Valor y ineficiencias", "Inversión", "Indicadores y proyecciones",
                     "Sensibilidad y riesgo", "Situaciones especiales", "Histórico", "Zona"])
        with t[0]:
            prov = a.get("provenance") or {}
            rows = []
            for k, lbl in [("address", "Dirección"), ("municipality", "Municipio"), ("district", "Barrio"),
                           ("postal_code", "C.P."), ("surface_built", "Sup. construida m²"), ("surface_useful", "Sup. útil m²"),
                           ("rooms", "Habitaciones"), ("baths", "Baños"), ("floor", "Planta"), ("lift", "Ascensor"),
                           ("garage", "Garaje"), ("storage", "Trastero"), ("condition", "Estado"), ("year_built", "Año"),
                           ("energy_cert", "Cert. energético"), ("cadastral_ref", "Ref. catastral"), ("advertiser", "Anunciante"),
                           ("published_at", "Publicado"), ("updated_at", "Actualizado"), ("first_seen", "Detectado por primera vez"),
                           ("last_seen", "Visto por última vez"), ("listing_status", "Estado del anuncio")]:
                v = a.get(k)
                rows.append({"Campo": lbl, "Valor": "—" if v in (None, "") else str(v),
                             "Condición del dato": prov.get(k, "desconocido" if v in (None, "") else "declarado")})
            st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
            st.markdown("**Situación jurídica y comercial (circunstancias detectadas)**")
            fl = a.get("flags") or {}
            if fl:
                st.dataframe(pd.DataFrame([{"Circunstancia": v["label"], "Condición": v.get("status"), "Evidencia": v.get("evidence", "")[:160],
                                            "Fuentes": ", ".join(v.get("sources", []))} for v in fl.values()]), hide_index=True,
                             use_container_width=True)
            else:
                st.write("No se han detectado circunstancias especiales en la información disponible (no equivale a confirmarlas como inexistentes).")
            if a.get("validation_warnings"):
                st.caption("Avisos de validación: " + "; ".join(a["validation_warnings"]))
            if a.get("catastro"):
                st.markdown("**Contraste con el Catastro (dato observado)**")
                st.json(a["catastro"])
            ph = [p for p in a.get("photos") or [] if str(p).startswith("http")]
            if ph:
                st.image(ph[:6], width=220)
            with st.expander("Descripción"):
                st.write(a.get("description"))
        with t[1]:
            rent = a.get("rent") or {}
            st.markdown(f"**Método:** {rent.get('method') or '—'} · **Confianza:** {rent.get('confidence')}")
            mo = rent.get("monthly") or {}
            c = st.columns(3)
            for i, k in enumerate(["conservador", "central", "optimista"]):
                c[i].metric(f"Escenario {k}", eur(mo.get(k)) + "/mes")
            stt = rent.get("stats") or {}
            if stt:
                st.write(f"€/m²: mediana {num(stt['median_m2'], 2)} · P25 {num(stt['p25_m2'], 2)} · P75 {num(stt['p75_m2'], 2)} · "
                         f"P10–P90 {num(stt['p10_m2'], 2)}–{num(stt['p90_m2'], 2)} · CV {pct(stt.get('cv'))} · n = {stt['n']}")
            if rent.get("effective_reference"):
                st.success(f"Referencia de contratos (precio efectivo): {rent['effective_reference']}")
            else:
                st.caption("Precios anunciados (oferta). No hay referencia de contratos importada para este municipio.")
            z = rent.get("zone") or {}
            dtr = rent.get("days_to_rent") or {}
            st.write(f"Oferta de alquiler en el municipio: {z.get('n_offer', 0)} anuncios · mediana {num(z.get('median_m2'), 2)} €/m² · "
                     f"Tiempo de comercialización: {num(dtr.get('days'))} días ({dtr.get('status')}: {dtr.get('method')})")
            st.caption("Tasa de desocupación: se usa el supuesto configurado "
                       f"({cfg['operating_costs']['vacancy_months_per_year']} meses/año) salvo historial suficiente.")
            for n in rent.get("notes") or []:
                st.caption("• " + n)
            if rent.get("comparables"):
                st.dataframe(pd.DataFrame(rent["comparables"]), hide_index=True, use_container_width=True,
                             column_config={"url": st.column_config.LinkColumn("url", display_text="abrir")})
        with t[2]:
            v = a.get("value") or {}
            ie = a.get("inefficiency") or {}
            c = st.columns(4)
            c[0].metric("Valor de mercado estimado", eur(v.get("value")))
            rg = v.get("range")
            c[1].metric("Rango P25–P75", f"{eur(rg[0])} – {eur(rg[1])}" if rg else "—")
            c[2].metric("Descuento aparente", pct(ie.get("apparent_discount")))
            c[3].metric("Descuento ajustado", pct(ie.get("adjusted_discount")))
            st.caption(f"Método: {v.get('method') or '—'} · Confianza: {v.get('confidence')}")
            for n in v.get("notes") or []:
                st.caption("• " + n)
            if ie.get("adjusted_breakdown"):
                st.write("Descomposición del descuento ajustado:", {k: eur(x) for k, x in ie["adjusted_breakdown"].items()})
            st.markdown("**Señales de ineficiencia**")
            for s_ in ie.get("signals") or ["Ninguna señal detectada con los datos disponibles"]:
                st.write("• " + s_)
            if v.get("comparables"):
                with st.expander(f"{len(v['comparables'])} comparables de venta"):
                    st.dataframe(pd.DataFrame(v["comparables"]), hide_index=True, use_container_width=True,
                                 column_config={"url": st.column_config.LinkColumn("url", display_text="abrir")})
        with t[3]:
            if not fin:
                st.info("Modelo financiero no calculable para este inmueble: " + "; ".join(a.get("model_notes") or []))
            else:
                st.write(f"Precio de adquisición considerado: **{eur(a.get('acquisition_price_assumed'))}** ({a.get('acquisition_price_basis')})")
                items = fin["acquisition"]["items"]
                st.dataframe(pd.DataFrame([{"Concepto": "Precio", "Importe": a.get("acquisition_price_assumed")}] +
                                          [{"Concepto": k, "Importe": x} for k, x in items.items()] +
                                          [{"Concepto": "INVERSIÓN TOTAL", "Importe": fin["total_investment"]}]),
                             hide_index=True, column_config={"Importe": st.column_config.NumberColumn(format="%.0f €")})
                st.caption(" · ".join(fin["acquisition"]["notes"]) + " · " + cfg["taxes"]["taxes_source_note"])
                st.write(f"Capital propio: **{eur(fin['equity'])}** · Préstamo: {eur(fin['loan'])} · Cuota: {eur(fin['monthly_payment'])}/mes · "
                         f"Primer mes con renta: {fin['start_month'] + 1}")
                inp = fin["inputs"]
                st.markdown("**Gastos recurrentes (año 1, supuestos marcados)**")
                cp = a.get("cost_provenance") or {}
                st.dataframe(pd.DataFrame([
                    {"Gasto": "Comunidad (mes)", "Importe": inp["community_monthly"], "Condición": cp.get("community")},
                    {"Gasto": "IBI (año)", "Importe": inp["ibi_annual"], "Condición": cp.get("ibi")},
                    {"Gasto": "Seguro (año)", "Importe": inp["insurance_annual"], "Condición": "supuesto"},
                    {"Gasto": "Mantenimiento (% renta)", "Importe": inp["maintenance_pct"] * 100, "Condición": "supuesto"},
                    {"Gasto": "Gestión (% renta)", "Importe": inp["management_pct"] * 100, "Condición": "supuesto"},
                    {"Gasto": "Impagos/seguro (% renta)", "Importe": inp["default_pct"] * 100, "Condición": "supuesto"},
                    {"Gasto": "Desocupación (meses/año)", "Importe": inp["vacancy_months"], "Condición": "supuesto"},
                    {"Gasto": "Extraordinarios (% renta)", "Importe": inp["extraordinary_pct"] * 100, "Condición": "supuesto"},
                ]), hide_index=True)
        with t[4]:
            if fin:
                labels_i = [("gross_yield_price", "Rentab. bruta s/ precio", pct), ("gross_yield_investment", "Rentab. bruta s/ inversión", pct),
                            ("net_yield_pre_tax", "Rentab. neta antes de impuestos", pct), ("net_yield_post_tax", "Rentab. neta después de impuestos", pct),
                            ("cash_flow_monthly_post_tax", "Cash flow mensual (desp. imp.)", eur), ("cash_flow_annual_post_tax", "Cash flow anual (desp. imp.)", eur),
                            ("cash_on_cash", "Cash-on-cash", pct), ("roic", "ROIC (NOPAT/capital invertido)", pct), ("irr", f"TIR ({inp['horizon']} años, con venta)", pct),
                            ("npv", f"VAN ({pct(inp['discount_rate'])})", eur), ("dscr", "DSCR", lambda x: num(x, 2)),
                            ("payback_years", "Recuperación (años, solo flujos)", num), ("break_even_occupancy", "Ocupación mínima de equilibrio", pct),
                            ("min_rent_monthly", "Alquiler mínimo (CF = 0)", eur), ("max_price_for_target", "Precio máx. para rentab. objetivo", eur)]
                st.dataframe(pd.DataFrame([{"Indicador": l, "Valor": f(ind.get(k))} for k, l, f in labels_i if k in ind]), hide_index=True)
                st.markdown("**Contado vs financiado / persona física vs sociedad**")
                st.dataframe(pd.DataFrame(a.get("comparison") or {}).T, use_container_width=True)
                pr = fin.get("projections") or {}
                st.markdown("**Proyecciones** (el principal amortizado aumenta el patrimonio; no se suma al flujo de caja)")
                st.dataframe(pd.DataFrame([{"Año": h, "CF acumulado desp. imp.": p["cum_cash_flow_post_tax"], "Valor inmueble": p["value"],
                                            "Deuda pendiente": p["loan_balance"], "Principal amortizado": p["principal_repaid"],
                                            "Patrimonio neto": p["net_worth"], "Rentab. total (venta)": p["total_return_pct"],
                                            "TIR si vende": p["irr_if_sold"]} for h, p in pr.items()]),
                             hide_index=True, column_config={c_: st.column_config.NumberColumn(format="%.0f €") for c_ in
                                                             ["CF acumulado desp. imp.", "Valor inmueble", "Deuda pendiente", "Principal amortizado", "Patrimonio neto"]})
                yrs = pd.DataFrame(fin["years"])
                fig = go.Figure(go.Bar(x=yrs["year"], y=yrs["cf_post_tax"], marker_color=[viz.BLUE if x >= 0 else viz.RED for x in yrs["cf_post_tax"]],
                                       hovertemplate="Año %{x}: %{y:,.0f} €<extra></extra>"))
                st.plotly_chart(viz.style(fig, "Flujo de caja anual después de impuestos (€)"), use_container_width=True)
                fig = go.Figure(go.Scatter(x=yrs["year"], y=yrs["equity_position"], mode="lines", line={"color": viz.BLUE, "width": 2},
                                           hovertemplate="Año %{x}: %{y:,.0f} €<extra></extra>"))
                st.plotly_chart(viz.style(fig, "Patrimonio neto en el inmueble (valor − deuda) (€)"), use_container_width=True)
        with t[5]:
            sens = a.get("sensitivity") or []
            if sens:
                base = sens[0]["net_yield_pre_tax"] or 0
                sdf = pd.DataFrame(sens)
                st.plotly_chart(viz.diverging_bars(sdf["escenario"][1:].tolist(), [(x or 0) - base for x in sdf["net_yield_pre_tax"][1:]],
                                                   f"Variación de la rentabilidad neta respecto a la base ({pct(base)})"),
                                use_container_width=True)
                st.dataframe(sdf, hide_index=True, use_container_width=True)
            sc_ = a.get("scenarios")
            if sc_:
                st.markdown("**Escenarios combinados**")
                st.dataframe(pd.DataFrame(sc_).T, use_container_width=True)
            mc = a.get("montecarlo") or {}
            st.markdown("**Simulación Monte Carlo**")
            if mc.get("executed"):
                c = st.columns(4)
                c[0].metric("TIR P5", pct(mc["irr_p5"]))
                c[1].metric("TIR mediana", pct(mc["irr_p50"]))
                c[2].metric("TIR P95", pct(mc["irr_p95"]))
                c[3].metric("P(TIR < 0)", pct(mc["prob_irr_negative"]))
                if mc.get("irr_bins"):
                    b = mc["irr_bins"]
                    fig = go.Figure(go.Bar(x=[(b[i] + b[i + 1]) / 2 for i in range(len(b) - 1)], y=mc["irr_histogram"],
                                           marker_color=viz.BLUE, hovertemplate="TIR %{x:.1%}: %{y} simulaciones<extra></extra>"))
                    st.plotly_chart(viz.style(fig, f"Distribución simulada de la TIR ({mc['iterations']} iteraciones)", xfmt=".0%"),
                                    use_container_width=True)
                st.caption(mc["assumptions"])
            else:
                st.info(mc.get("reason") or "No ejecutada")
        with t[6]:
            st.markdown("**Reforma**")
            st.json(a.get("renovation") or {})
            st.markdown("**Ocupación / posesión**")
            st.json(a.get("occupation") or {})
            if a.get("auction"):
                st.markdown("**Subasta**")
                st.json(a["auction"])
        with t[7]:
            ph = pd.DataFrame(a.get("price_history") or [])
            if len(ph) >= 2:
                fig = go.Figure()
                for uid, g in ph.groupby("uid"):
                    fig.add_trace(go.Scatter(x=g["observed_at"], y=g["price"], mode="lines+markers", name=uid,
                                             line={"width": 2}, marker={"size": 8}))
                st.plotly_chart(viz.style(fig, "Historial de precios (€)"), use_container_width=True)
            st.dataframe(ph, hide_index=True, use_container_width=True)
            st.markdown("**Eventos** (la retirada de un anuncio no implica venta)")
            st.dataframe(pd.DataFrame(a.get("events") or []), hide_index=True, use_container_width=True)
        with t[8]:
            st.json(a.get("municipality_data") or {})

# ============================================================== mapas
with tabs[2]:
    if not res or not res["analyses"]:
        st.info("Realice una búsqueda.")
    else:
        df = pd.DataFrame([table_row(a) for a in res["analyses"]])
        g = df.dropna(subset=["lat", "lon"])
        st.caption("Ubicación: exacta/aproximada según la fuente; los inmuebles sin coordenadas se sitúan en el centro de su municipio.")
        scored = g[g["Puntuación"].notna()]
        unscored = g[g["Puntuación"].isna()]
        fig = go.Figure()
        if len(unscored):
            fig.add_trace(go.Scattermap(lat=unscored["lat"], lon=unscored["lon"], mode="markers", name="Puntuación no calculable",
                                        marker={"size": 10, "color": viz.MISSING},
                                        text=unscored["Inmueble"] + "<br>" + unscored["Municipio"].astype(str),
                                        hovertemplate="%{text}<extra></extra>"))
        if len(scored):
            fig.add_trace(go.Scattermap(lat=scored["lat"], lon=scored["lon"], mode="markers", name="Puntuación",
                                        marker={"size": 12, "color": scored["Puntuación"], "colorscale": viz.SEQ_SCALE,
                                                "cmin": 0, "cmax": 100, "colorbar": {"title": "Punt."}},
                                        text=scored["Inmueble"] + "<br>" + scored["Municipio"].astype(str) + "<br>Puntuación " +
                                        scored["Puntuación"].round(0).astype(str),
                                        hovertemplate="%{text}<extra></extra>"))
        c = eng.geo.find(cfg["geo"]["default_center"])
        fig.update_layout(map={"style": "open-street-map", "center": {"lat": c.lat, "lon": c.lon}, "zoom": 9}, height=560,
                          margin={"l": 0, "r": 0, "t": 30, "b": 0}, legend={"orientation": "h", "y": 1.04})
        st.plotly_chart(fig, use_container_width=True)
        mdf = pd.DataFrame(eng.municipalities())
        if "gross_yield_zone" in mdf:
            z = mdf.dropna(subset=["gross_yield_zone", "lat"])
            if len(z):
                fig = go.Figure(go.Scattermap(lat=z["lat"], lon=z["lon"], mode="markers+text", text=z["municipality"],
                                              textposition="top right",
                                              marker={"size": 18, "color": z["gross_yield_zone"], "colorscale": viz.SEQ_SCALE,
                                                      "colorbar": {"title": "Rent. bruta", "tickformat": ".1%"}},
                                              customdata=z[["gross_yield_zone", "n_sale_listings", "n_rent_listings"]],
                                              hovertemplate="%{text}<br>Rentab. bruta zona %{customdata[0]:.1%}<br>"
                                                            "Anuncios venta %{customdata[1]} · alquiler %{customdata[2]}<extra></extra>"))
                fig.update_layout(map={"style": "open-street-map", "center": {"lat": c.lat, "lon": c.lon}, "zoom": 8.5}, height=500,
                                  margin={"l": 0, "r": 0, "t": 30, "b": 0}, title="Rentabilidad bruta media por municipio (alquiler/venta anunciados)")
                st.plotly_chart(fig, use_container_width=True)
        else:
            st.caption("El mapa de rentabilidad por zonas requiere anuncios de venta y alquiler en los municipios.")

# ============================================================== municipios
with tabs[3]:
    mdf = pd.DataFrame(eng.municipalities())
    st.caption("Cada municipio se estudia como mercado independiente. Fuentes: INE (Padrón, ADRH, IPVA, VTE) y anuncios del histórico.")
    st.dataframe(mdf.drop(columns=[c_ for c_ in ("lat", "lon") if c_ in mdf]), hide_index=True, use_container_width=True)
    for col, title, fmt in [("population_growth", "Crecimiento anual de población (Padrón)", ".1%"),
                            ("income_household", "Renta neta media por hogar (€, ADRH)", ",.0f"),
                            ("rent_index_yoy", "Variación interanual del alquiler (IPVA, %)", ".1f"),
                            ("rent_median_m2", "Alquiler anunciado mediano (€/m²)", ".2f"),
                            ("sale_median_m2", "Precio de venta anunciado mediano (€/m²)", ",.0f"),
                            ("gross_yield_zone", "Rentabilidad bruta media de la zona", ".1%")]:
        if col in mdf and mdf[col].notna().any():
            d = mdf.dropna(subset=[col]).sort_values(col, ascending=False)
            st.plotly_chart(viz.bar_single(d["municipality"], d[col], title, horizontal=True, fmt=fmt,
                                           hover="%{y}: %{x:" + fmt + "}<extra></extra>", height=max(300, 22 * len(d) + 80))
                            .update_yaxes(autorange="reversed"), use_container_width=True)

# ============================================================== mercado
with tabs[4]:
    all_l = eng.db.all_listings()
    sale = [l for l in all_l if l.operation == "venta" and l.price]
    rentl = [l for l in all_l if l.operation == "alquiler" and l.price]
    c1, c2 = st.columns(2)
    if sale:
        c1.plotly_chart(viz.histogram([l.price for l in sale], "Distribución de precios de venta anunciados", "Precio (€)", fmt=",.0f"),
                        use_container_width=True)
    if rentl:
        c2.plotly_chart(viz.histogram([l.price for l in rentl], "Distribución de alquileres anunciados", "Renta (€/mes)", fmt=",.0f"),
                        use_container_width=True)
    ph = pd.DataFrame(eng.db.price_history([l.uid for l in sale]))
    if len(ph) and ph["observed_at"].str[:7].nunique() >= 2:
        ph["mes"] = ph["observed_at"].str[:7]
        ev = ph.groupby("mes")["price"].median().reset_index()
        fig = go.Figure(go.Scatter(x=ev["mes"], y=ev["price"], mode="lines+markers", line={"color": viz.BLUE, "width": 2},
                                   marker={"size": 8}, hovertemplate="%{x}: %{y:,.0f} €<extra></extra>"))
        st.plotly_chart(viz.style(fig, "Evolución temporal: precio mediano observado (€)"), use_container_width=True)
    else:
        st.caption("La evolución temporal del mercado aparecerá cuando haya al menos dos meses de histórico.")
    ev = pd.DataFrame(eng.db.events(since=None))
    if len(ev):
        st.markdown("**Últimos cambios detectados** (retirado ≠ vendido)")
        st.dataframe(ev.sort_values("at", ascending=False).head(300), hide_index=True, use_container_width=True)
    boe = eng.db.market_refs("boe_edicto")
    if boe:
        st.markdown("**Anuncios de subasta judicial (BOE datos abiertos) en partidos judiciales vigilados**")
        st.dataframe(pd.DataFrame([r["data"] for r in boe]), hide_index=True, use_container_width=True,
                     column_config={"portal_url": st.column_config.LinkColumn("Portal", display_text="abrir"),
                                    "url": st.column_config.LinkColumn("BOE", display_text="abrir")})

# ============================================================== cobertura
with tabs[5]:
    if res:
        cov = res["coverage"]
        st.warning(cov["advertencia"])
        st.dataframe(pd.DataFrame([{"Concepto": k, "Valor": str(v)} for k, v in cov.items()
                                   if k not in ("sources", "fuentes_no_automaticas", "advertencia")]), hide_index=True,
                     use_container_width=True)
        st.markdown("**Fuentes consultadas en la última actualización**")
        st.dataframe(pd.DataFrame(cov["sources"]), hide_index=True, use_container_width=True)
    st.markdown("**Catálogo de fuentes y modo de integración**")
    st.dataframe(pd.DataFrame(CATALOG), hide_index=True, use_container_width=True,
                 column_config={"enlace": st.column_config.LinkColumn("enlace")})

# ============================================================== importar
with tabs[6]:
    imp = resolve_path(cfg["general"]["import_dir"])
    st.markdown(f"""
**Vías de incorporación de anuncios** (carpeta `{imp}`):
1. **CSV/Excel** con la plantilla (`python -m inmointel template`): portales, agencias, bancos o anotación manual.
2. **Fichas web guardadas** (Ctrl+S en el navegador) en `{imp / 'html'}`.
3. **Portal de Subastas del BOE**: guarde el listado y las fichas en `{imp / 'boe'}`.
4. **Referencias oficiales** (SERPAVI, Notariado, Registradores, SEPE, SNCZI) en `referencias_mercado.csv`.
5. **API de Idealista**: credenciales en `.env`.
""")
    up = st.file_uploader("Subir ficheros (CSV/XLSX → anuncios; HTML → fichas o páginas del BOE)", accept_multiple_files=True)
    if up:
        for f in up:
            name = f.name.lower()
            if name.endswith((".htm", ".html")):
                data = f.getvalue()
                sub = "boe" if b"subastas.boe.es" in data or b"detalleSubasta" in data or b"resultado-busqueda" in data else "html"
                (imp / sub).mkdir(parents=True, exist_ok=True)
                (imp / sub / f.name).write_bytes(data)
            else:
                imp.mkdir(parents=True, exist_ok=True)
                (imp / f.name).write_bytes(f.getvalue())
        st.success(f"{len(up)} fichero(s) guardados. Pulse «Actualizar fuentes».")
    st.markdown("**Alta manual de un anuncio**")
    with st.form("manual"):
        c = st.columns(4)
        mt = c[0].selectbox("Operación", ["venta", "alquiler"])
        mty = c[1].selectbox("Tipo", ["piso", "casa", "chalet", "local", "garaje", "otros"])
        mmun = c[2].selectbox("Municipio", sorted(m.name for m in eng.geo.municipalities.values()))
        mprice = c[3].number_input("Precio (€ o €/mes)", 0.0, 1e8, 0.0)
        c = st.columns(4)
        msup = c[0].number_input("Superficie m²", 0.0, 10000.0, 0.0)
        mrooms = c[1].number_input("Habitaciones", 0, 20, 0)
        mstate = c[2].selectbox("Estado", ["", "buen estado", "a reformar", "a estrenar"])
        murl = c[3].text_input("Enlace")
        mdesc = st.text_area("Descripción (se analizan ocupación, cargas, etc.)")
        if st.form_submit_button("Añadir"):
            p = imp / "manual_anuncios.csv"
            row = pd.DataFrame([{"fuente": "manual", "url": murl, "operacion": mt, "tipo": mty, "precio": mprice,
                                 "superficie_construida": msup or None, "habitaciones": mrooms or None, "estado": mstate,
                                 "municipio": mmun, "descripcion": mdesc, "titulo": f"{mty} en {mmun}"}])
            imp.mkdir(parents=True, exist_ok=True)
            row.to_csv(p, mode="a", header=not p.exists(), index=False, encoding="utf-8-sig")
            st.success("Añadido. Pulse «Actualizar fuentes».")
    st.markdown("**Enlaces de búsqueda manual por fuente**")
    st.dataframe(pd.DataFrame(search_links(cfg["geo"]["default_center"])), hide_index=True, use_container_width=True,
                 column_config={"url": st.column_config.LinkColumn("url")})

# ============================================================== configuración
with tabs[7]:
    st.markdown("**Pesos de la puntuación** (se normalizan para sumar 100 %)")
    w = cfg["scoring"]["weights"]
    new = {}
    cols = st.columns(len(w))
    for i, (k, v) in enumerate(w.items()):
        new[k] = cols[i].number_input(k.replace("_", " "), 0.0, 1.0, float(v), 0.05)
    if st.button("Guardar pesos"):
        tot = sum(new.values()) or 1
        save_local_overrides({"scoring": {"weights": {k: round(v / tot, 4) for k, v in new.items()}}})
        st.cache_resource.clear()
        st.success("Guardado en config/local.yaml. Vuelva a buscar para recalcular.")
    st.markdown("**Alertas** (credenciales en `.env`: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, SMTP_*)")
    al = cfg["alerts"]
    en = st.checkbox("Alertas activadas", al["enabled"])
    r = al["rules"]
    c = st.columns(4)
    drop = c[0].number_input("Bajada de precio mínima (%)", 0.0, 50.0, r["price_drop_pct"] * 100) / 100
    hs = c[1].number_input("Puntuación destacada ≥", 0, 100, int(r["high_score"]))
    yi = c[2].number_input("Subida de rentabilidad (p.p.)", 0.0, 10.0, r["yield_increase_pp"] * 100) / 100
    na = c[3].checkbox("Avisar de nuevas subastas", r["new_auction"])
    if st.button("Guardar alertas"):
        save_local_overrides({"alerts": {"enabled": en, "rules": {"price_drop_pct": drop, "high_score": hs,
                                                                  "yield_increase_pp": yi, "new_auction": na}}})
        st.cache_resource.clear()
        st.success("Guardado.")
    st.markdown("**Supuestos y parámetros fiscales vigentes** (edítelos en `config/local.yaml`)")
    st.json({k: cfg[k] for k in ("taxes", "acquisition_costs", "operating_costs", "renovation", "occupation", "valuation")})
    if st.button("Copia de seguridad ahora"):
        st.success(f"Copia: {backup(cfg)}")
