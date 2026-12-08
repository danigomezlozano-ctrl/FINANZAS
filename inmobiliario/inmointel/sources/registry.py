"""Catálogo de fuentes: viabilidad, modo de integración y enlaces.

Evaluación realizada el 2026-12-08 (fase 1 del proyecto). Los estados de las
plataformas bancarias cambian con frecuencia; el campo `verificado` indica
qué se ha comprobado y cómo. El programa NUNCA afirma cobertura total: las
fuentes no automáticas se marcan como tales en el informe de cobertura.
"""
from __future__ import annotations

from urllib.parse import quote

from .base import ASSISTED, AUTOMATIC, LINK_ONLY, NEEDS_CREDENTIALS

CATALOG: list[dict] = [
    # ------------------------------------------------------------ portales
    {"id": "idealista", "grupo": "Portal", "nombre": "Idealista", "modo": NEEDS_CREDENTIALS,
     "integracion": "API oficial de búsqueda (developers.idealista.com), concedida bajo solicitud y con cuota limitada.",
     "alternativa": "Exportación/anotación en plantilla CSV o ficha guardada (data/import).",
     "enlace": "https://www.idealista.com/venta-viviendas/{slug}-toledo/",
     "verificado": "No se realiza scraping de la web: sus condiciones de uso no lo autorizan."},
    {"id": "fotocasa", "grupo": "Portal", "nombre": "Fotocasa (Adevinta)", "modo": ASSISTED,
     "integracion": "Sin API pública para particulares.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.fotocasa.es/es/comprar/viviendas/{slug}/todas-las-zonas/l", "verificado": "Sin API pública conocida."},
    {"id": "pisos_com", "grupo": "Portal", "nombre": "Pisos.com", "modo": ASSISTED,
     "integracion": "Sin API pública.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.pisos.com/venta/pisos-{slug}/", "verificado": "Sin API pública conocida."},
    {"id": "habitaclia", "grupo": "Portal", "nombre": "Habitaclia (Adevinta)", "modo": ASSISTED,
     "integracion": "Sin API pública; cobertura centrada en Cataluña.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.habitaclia.com/viviendas-{slug}.htm", "verificado": "Sin API pública conocida."},
    {"id": "yaencontre", "grupo": "Portal", "nombre": "Yaencontre", "modo": ASSISTED,
     "integracion": "Sin API pública.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.yaencontre.com/venta/viviendas/{slug}", "verificado": "Sin API pública conocida."},
    {"id": "milanuncios", "grupo": "Portal", "nombre": "Milanuncios (Adevinta)", "modo": ASSISTED,
     "integracion": "Sin API pública; muchos anuncios de particulares.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.milanuncios.com/venta-de-pisos-en-{slug}/", "verificado": "Sin API pública conocida."},
    {"id": "indomio", "grupo": "Portal", "nombre": "Indomio", "modo": ASSISTED,
     "integracion": "Sin API pública.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.indomio.es/venta-casas/{slug}/", "verificado": "Sin API pública conocida."},
    {"id": "agencias_locales", "grupo": "Portal", "nombre": "Agencias inmobiliarias locales", "modo": ASSISTED,
     "integracion": "Webs heterogéneas; muchas publican datos schema.org que el importador de fichas reconoce.",
     "alternativa": "Ficha guardada (data/import/html) o plantilla CSV.", "enlace": "", "verificado": "-"},
    # ------------------------------------------------- activos bancarios
    {"id": "servihabitat", "grupo": "Bancario/servicer", "nombre": "Servihabitat", "modo": ASSISTED,
     "integracion": "Portal comercial sin API pública. Prensa sectorial (2026) informa de su compra por Pollen Street Capital e integración con Hipoges; adjudicatario provisional de la gestión de activos de Sareb.",
     "alternativa": "Plantilla CSV / ficha guardada.", "enlace": "https://www.servihabitat.com/",
     "verificado": "Búsqueda web 2026-12-08 (fuentes secundarias: Brainsre, Alimarket). Verificar."},
    {"id": "solvia", "grupo": "Bancario/servicer", "nombre": "Solvia", "modo": ASSISTED,
     "integracion": "Portal comercial sin API pública; servicer de Sareb según la propia Sareb.",
     "alternativa": "Plantilla CSV / ficha guardada.", "enlace": "https://www.solvia.es/", "verificado": "Búsqueda web 2026-12-08. Verificar."},
    {"id": "aliseda", "grupo": "Bancario/servicer", "nombre": "Aliseda (Aliseda-Anticipa)", "modo": ASSISTED,
     "integracion": "Portal comercial sin API pública; adjudicataria provisional (con Servihabitat) de la gestión de Sareb.",
     "alternativa": "Plantilla CSV / ficha guardada.", "enlace": "https://www.alisedainmobiliaria.com/",
     "verificado": "Búsqueda web 2026-12-08. Verificar dominio y estado."},
    {"id": "altamira", "grupo": "Bancario/servicer", "nombre": "Altamira (doValue)", "modo": ASSISTED,
     "integracion": "Portal comercial sin API pública.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.altamirainmuebles.com/", "verificado": "Búsqueda web 2026-12-08. Verificar."},
    {"id": "haya", "grupo": "Bancario/servicer", "nombre": "Haya Real Estate", "modo": ASSISTED,
     "integracion": "Portal comercial sin API pública.", "alternativa": "Plantilla CSV / ficha guardada.",
     "enlace": "https://www.haya.es/", "verificado": "Búsqueda web 2026-12-08. Verificar."},
    {"id": "sareb", "grupo": "Bancario/servicer", "nombre": "Sareb / Casa 47 (antes SEPES)", "modo": LINK_ONLY,
     "integracion": "En 2025-2026 Sareb traspasó unas 40.000 viviendas y 2.400 suelos a la empresa pública Casa 47 para alquiler asequible (no vuelven a la venta). El resto lo comercializan sus servicers; Sareb prevé su liquidación en 2027.",
     "alternativa": "Revisar los portales de los servicers.", "enlace": "https://www.sareb.es/",
     "verificado": "Búsqueda web 2026-12-08 (idealista/news, Rankia, El Español). Verificar."},
    # ----------------------------------------------------------- subastas
    {"id": "boe_subastas", "grupo": "Subastas", "nombre": "Portal de Subastas del BOE (judiciales, notariales, AEAT, otras)",
     "modo": ASSISTED,
     "integracion": "El robots.txt del portal prohíbe el rastreo automatizado (Disallow: /). El programa genera la búsqueda filtrada y analiza las páginas que usted guarde.",
     "alternativa": "Guardar listado y fichas en data/import/boe/.",
     "enlace": "https://subastas.boe.es/subastas_ava.php", "verificado": "Comprobado 2026-12-08 (robots.txt y estructura HTML)."},
    {"id": "boe_datos_abiertos", "grupo": "Subastas", "nombre": "BOE datos abiertos (anuncios de subastas judiciales)",
     "modo": AUTOMATIC, "integracion": "API oficial del sumario diario: detecta nuevos anuncios de subasta de los partidos judiciales vigilados.",
     "alternativa": "-", "enlace": "https://www.boe.es/datosabiertos/", "verificado": "Probado 2026-12-08."},
    {"id": "aeat_subastas", "grupo": "Subastas", "nombre": "Subastas de la Agencia Tributaria", "modo": ASSISTED,
     "integracion": "Se celebran en el Portal de Subastas del BOE (identificadores SUB-AT): mismo tratamiento.",
     "alternativa": "Igual que el Portal de Subastas.", "enlace": "https://subastas.boe.es/", "verificado": "Observado en resultados reales 2026-12-08."},
    {"id": "tgss_subastas", "grupo": "Subastas", "nombre": "Subastas de la Seguridad Social", "modo": LINK_ONLY,
     "integracion": "Sede electrónica de la Seguridad Social y Portal de Subastas del BOE. No verificado desde el entorno de desarrollo.",
     "alternativa": "Plantilla CSV.", "enlace": "https://sede.seg-social.gob.es/", "verificado": "No verificado."},
    # ---------------------------------------------- estadística y oficiales
    {"id": "ine", "grupo": "Oficial", "nombre": "INE (Padrón, ADRH, IPVA, viviendas turísticas)", "modo": AUTOMATIC,
     "integracion": "API JSON oficial.", "alternativa": "-", "enlace": "https://servicios.ine.es/wstempus/js/ES/",
     "verificado": "Probado 2026-12-08: Padrón 2026, ADRH 2024, IPVA 2024, VTE 2026."},
    {"id": "catastro", "grupo": "Oficial", "nombre": "Dirección General del Catastro (OVC)", "modo": AUTOMATIC,
     "integracion": "Servicios web públicos: datos por referencia catastral o coordenadas (contraste de superficie y año).",
     "alternativa": "-", "enlace": "https://ovc.catastro.meh.es/", "verificado": "Probado 2026-12-08."},
    {"id": "mivau", "grupo": "Oficial", "nombre": "Ministerio de Vivienda (SERPAVI alquiler efectivo, valor tasado)", "modo": ASSISTED,
     "integracion": "Publica ficheros descargables; las URLs cambian con frecuencia (las probadas devolvían 404).",
     "alternativa": "Descargar y cargar en data/import/referencias_mercado.csv (tipos alquiler_efectivo_m2, venta_tasacion_m2).",
     "enlace": "https://www.mivau.gob.es/", "verificado": "2026-12-08: páginas consultadas no encontradas (404)."},
    {"id": "registradores", "grupo": "Oficial", "nombre": "Colegio de Registradores (Estadística Registral)", "modo": ASSISTED,
     "integracion": "Informes periódicos en PDF/Excel.", "alternativa": "referencias_mercado.csv (venta_efectiva_m2).",
     "enlace": "https://www.registradores.org/", "verificado": "No accesible desde el entorno de desarrollo."},
    {"id": "notariado", "grupo": "Oficial", "nombre": "Consejo General del Notariado (Portal Estadístico)", "modo": ASSISTED,
     "integracion": "Precios escriturados por municipio/código postal en su portal estadístico.",
     "alternativa": "referencias_mercado.csv (venta_efectiva_m2).", "enlace": "https://www.notariado.org/",
     "verificado": "No accesible desde el entorno de desarrollo."},
    {"id": "bde", "grupo": "Oficial", "nombre": "Banco de España (tipos hipotecarios)", "modo": LINK_ONLY,
     "integracion": "Use el tipo de su oferta hipotecaria; el BdE publica tipos medios de referencia.",
     "alternativa": "Parámetro de búsqueda 'tipo de interés'.", "enlace": "https://www.bde.es/",
     "verificado": "No accesible desde el entorno de desarrollo."},
    {"id": "ayto_toledo", "grupo": "Oficial", "nombre": "Ayuntamiento de Toledo (datos abiertos, urbanismo POM)", "modo": LINK_ONLY,
     "integracion": "Consultas urbanísticas puntuales.", "alternativa": "Notas en la ficha.", "enlace": "https://www.toledo.es/",
     "verificado": "No accesible desde el entorno de desarrollo."},
    {"id": "jccm", "grupo": "Oficial", "nombre": "Junta de Comunidades de Castilla-La Mancha (datos abiertos, portal tributario)", "modo": LINK_ONLY,
     "integracion": "Normativa tributaria (ITP) y datos abiertos.", "alternativa": "Parámetros fiscales en config.",
     "enlace": "https://datosabiertos.castillalamancha.es/", "verificado": "Tipos ITP revisados 2026-12-08 (portal tributario JCCM)."},
    {"id": "sepe", "grupo": "Oficial", "nombre": "SEPE (paro registrado por municipio)", "modo": ASSISTED,
     "integracion": "Ficheros de datos abiertos mensuales.", "alternativa": "referencias_mercado.csv (paro).",
     "enlace": "https://www.sepe.es/", "verificado": "No accesible desde el entorno de desarrollo."},
    {"id": "snczi", "grupo": "Oficial", "nombre": "SNCZI - MITECO (riesgo de inundación)", "modo": LINK_ONLY,
     "integracion": "Visor cartográfico de zonas inundables.", "alternativa": "referencias_mercado.csv (riesgo_inundacion).",
     "enlace": "https://sig.miteco.gob.es/snczi/", "verificado": "No accesible desde el entorno de desarrollo."},
    {"id": "osm", "grupo": "Oficial", "nombre": "OpenStreetMap (Nominatim) y OSRM", "modo": AUTOMATIC,
     "integracion": "Geocodificación y tiempos por carretera (servidores públicos con límite de uso; caché local).",
     "alternativa": "OSRM propio para uso intensivo.", "enlace": "https://www.openstreetmap.org/", "verificado": "Probado 2026-12-08."},
]


def slug(municipality: str) -> str:
    from ..normalize import strip_accents
    return strip_accents(municipality).lower().replace(" ", "-")


def search_links(municipality: str, max_price: float | None = None) -> list[dict]:
    """Enlaces de búsqueda manual por fuente (formato orientativo: si el portal
    cambia sus URLs, el enlace lleva a su página principal)."""
    out = []
    for s in CATALOG:
        if not s.get("enlace"):
            continue
        url = s["enlace"].replace("{slug}", quote(slug(municipality)))
        out.append({"fuente": s["nombre"], "grupo": s["grupo"], "url": url, "modo": s["modo"]})
    from .boe_subastas import search_url
    out.append({"fuente": "Portal de Subastas BOE - búsqueda filtrada", "grupo": "Subastas",
                "url": search_url("45", localidad=None), "modo": ASSISTED})
    return out
