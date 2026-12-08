# Fase 1 — Investigación de fuentes y viabilidad técnica

Fecha de la evaluación: **2026-12-08**. Método: pruebas de acceso reales desde el entorno de
desarrollo (red restringida a hosts autorizados), lectura de `robots.txt` y búsquedas web para
el estado de las plataformas bancarias. El catálogo vivo está en
`inmointel/sources/registry.py` (`python -m inmointel sources`).

## Resumen

| Fuente | Integración | Estado comprobado |
|---|---|---|
| INE (API Tempus3) | **Automática** | Probada: Padrón 2026 por municipio, ADRH 2024 (renta por hogar y persona), IPVA 2024 (índice de alquiler de contratos, municipios >10.000 hab.), % de viviendas turísticas 2026. |
| Catastro (OVC) | **Automática** (contraste) | Probada: datos por referencia catastral (uso, superficie, año) y referencia por coordenadas. Requiere cabecera User-Agent. |
| BOE datos abiertos | **Automática** | Probada: sumario diario; los anuncios de subasta judicial (Sección IV) citan el identificador del Portal de Subastas. En 30 días se detectaron anuncios de juzgados de Toledo, Torrijos, Talavera e Illescas. |
| Portal de Subastas del BOE | **Asistida** | `robots.txt` = `Disallow: /`: no se automatiza. Se generan las búsquedas filtradas y se analizan las páginas guardadas. Parser validado con 14 subastas / 17 lotes reales de la provincia de Toledo (judiciales, concursales y AEAT). |
| Subastas AEAT | Asistida | Se celebran en el Portal de Subastas (SUB-AT): mismo tratamiento. |
| Subastas Seguridad Social | Enlace | No verificable desde el entorno de desarrollo. |
| OpenStreetMap / OSRM | Automática | Geocodificación de municipios y tiempos por carretera (servidores públicos con límite de uso; caché local). |
| Idealista | Requiere credenciales | API oficial bajo solicitud (cuota reducida). No se hace scraping de la web. |
| Fotocasa, Pisos.com, Habitaclia, Yaencontre, Milanuncios, Indomio | Asistida | Sin API pública: plantilla CSV o fichas guardadas (parser schema.org + texto). |
| Agencias locales | Asistida | Fichas guardadas / CSV. |
| Servihabitat, Solvia, Aliseda, Altamira, Haya | Asistida | Portales comerciales sin API. Prensa sectorial 2026: Servihabitat adquirida por Pollen Street Capital (con Hipoges); Aliseda-Anticipa y Servihabitat, adjudicatarios provisionales de la gestión de Sareb (proceso recurrido). Verificar. |
| Sareb / Casa 47 | Enlace | Sareb traspasó ~40.000 viviendas y 2.400 suelos a Casa 47 (antigua SEPES) para alquiler asequible: no vuelven al mercado de venta. Liquidación de Sareb prevista en 2027. |
| MIVAU (SERPAVI, valor tasado) | Asistida | Las páginas probadas devolvían 404; se importan los ficheros descargados (`referencias_mercado.csv`). |
| Notariado, Registradores | Asistida | No accesibles desde el entorno de desarrollo; precios escriturados importables. |
| Banco de España | Parámetro | Tipo de interés introducido en la búsqueda. |
| Ayto. Toledo, JCCM, SEPE, SNCZI | Enlace / importación | Urbanismo, paro, riesgo de inundación: importables como referencias. |

## Fiscalidad (Castilla-La Mancha)

- ITP general **9 %** (confirmado por consultas de la D.G. de Tributos JCCM de 2026).
- Ley 1/2026 CLM: 3 % para menores de 36 años (vivienda habitual, hipoteca >50 %, valor ≤240.000 €)
  y 6 % para primera vivienda habitual. **No suelen aplicar a inversión en alquiler.**
- AJD 1,5 % (compras con IVA). IVA 10 % vivienda nueva, 21 % locales/garajes no anejos.

Fuentes: portal tributario JCCM, guiafiscal.es, taxdown.es (consultadas el 2026-12-08).

## Implicaciones

- La cobertura de **anuncios** depende de lo que usted importe o de la API de Idealista. Para
  operar con datos reales de mercado, lo más eficaz es (1) solicitar la API de Idealista y
  (2) importar periódicamente búsquedas de los demás portales y servicers.
- Las **subastas** quedan cubiertas en detección (BOE datos abiertos) y en análisis (páginas
  guardadas del portal).
- Los **datos socioeconómicos** del INE se actualizan solos cada 30 días.
