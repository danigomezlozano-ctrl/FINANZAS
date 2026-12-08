# Arquitectura y metodología

## Módulos (`inmointel/`)

| Módulo | Función |
|---|---|
| `config.py` | `config/default.yaml` + `config/local.yaml` (o `INMOINTEL_CONFIG`) + `.env` (credenciales). |
| `models.py` | `Listing`, `SearchParams`, condición del dato (observado/declarado/inferido/estimado/supuesto/desconocido). |
| `db.py` | SQLite (WAL): anuncios, historial de precios, eventos, ejecuciones, cobertura, análisis, referencias de mercado, alertas, caché. Esquema portable a PostgreSQL. |
| `sources/` | Adaptadores: CSV/Excel, fichas HTML, Portal de Subastas (asistido), BOE datos abiertos, Idealista API, INE, Catastro, referencias oficiales, catálogo. |
| `normalize.py` | Números en formato español, tipología, estado, circunstancias especiales, porcentajes de propiedad, validación. |
| `geo.py` | Catálogo de municipios (INE + OSM), distancia, radio, polígonos, tiempo por carretera (OSRM), geocodificación con caché. |
| `dedup.py` | Agrupación conservadora del mismo inmueble entre fuentes; ficha consolidada con todas las fuentes y enlaces. |
| `history.py` | Eventos: nuevo, bajada/subida, retirado (≠ vendido), reaparición, cambio de descripción/situación. |
| `valuation.py` | Comparables ponderados (alquiler y venta), escenarios, confianza, referencias efectivas, validación leave-one-out. |
| `special.py` | Reforma (ligera/parcial/integral), ocupación (escenarios), subastas (precio supuesto, depósito, cargas, máximo justificable). |
| `finance.py` | Modelo financiero mensual, impuestos, venta, indicadores, proyecciones, precio máximo para objetivo. |
| `risk.py` | Sensibilidad, escenarios combinados, Monte Carlo condicionado a datos. |
| `inefficiency.py` | Señales de ineficiencia y descuento ajustado. |
| `scoring.py` | Puntuación 0-100 con pesos configurables; provisional / no calculable. |
| `analysis.py` | Ficha completa por inmueble y fila de la tabla principal. |
| `pipeline.py` | Orquestación, filtros obligatorios (solo precio máximo, ámbito y tipologías elegidas), cobertura. |
| `alerts.py` | Telegram y correo, sin duplicados. |
| `export.py` | Excel multihoja, CSV, copias de seguridad consistentes (API de backup de SQLite). |
| `cli.py`, `api.py` | Línea de comandos y API REST (FastAPI). |
| `app/streamlit_app.py` | Panel interactivo (Streamlit + Plotly + mapas OpenStreetMap). |

## Filtros

Solo excluyen los **parámetros obligatorios** del usuario: precio máximo (precio anunciado o,
en subastas, importe mínimo de entrada), ámbito geográfico (cuando se puede verificar) y
tipologías si se eligen. Los anuncios retirados y las subastas concluidas no se listan por
defecto (no son adquiribles) y se contabilizan en el informe de cobertura. Si la ubicación no
permite verificar el ámbito, el inmueble **se muestra** marcado como "ubicación no verificada".

## Valoración

1. Comparables de la misma familia tipológica dentro del radio (6 km) o del mismo municipio,
   superficie ±40 %.
2. Peso = proximidad × similitud de superficie × habitaciones × estado × ascensor × vigencia.
3. Mediana ponderada de €/m² (central), P25/P75 (conservador/optimista). Con menos de 5
   comparables, escenarios ±15/10 % (supuesto declarado).
4. Confianza según número de comparables y coeficiente de variación.
5. Valor de cierre = oferta × (1 − descuento de negociación supuesto), salvo que se importen
   precios escriturados (Notariado/Registradores), que pasan a ser la base.

## Modelo financiero

- Inversión total = precio + impuestos + gastos + reforma + mobiliario + costes especiales +
  contingencias. Préstamo = LTV × precio; el resto es capital propio.
- Simulación mensual: la renta empieza tras posesión + reforma + comercialización.
- NOI = rentas cobradas − gastos de explotación. CF = NOI − (intereses + principal) − impuestos.
  El principal amortizado no es gasto: incrementa el patrimonio neto (valor − deuda).
- IRPF: rendimiento neto con amortización del 3 % de la construcción, intereses y conservación
  limitados a los ingresos (exceso a 4 años), reducción configurable (50 % por defecto).
  Sociedad: IS sobre beneficio con compensación de bases negativas (no se modela el reparto
  de dividendos).
- Venta al horizonte: costes de venta, plusvalía municipal (supuesto) y ganancia patrimonial
  (base del ahorro o IS).

## Monte Carlo

Solo con ≥ 8 comparables de alquiler: la renta se remuestrea de los comparables (empírico);
desocupación, revalorización, desviación de reforma, tipos y retraso de posesión se muestrean
en rangos configurables. Las probabilidades se presentan como condicionadas a esos supuestos.

## Visualización

Paleta de referencia validada: rampa secuencial azul para magnitudes (puntuación,
rentabilidad por zona), divergente azul↔rojo con gris neutro para desviaciones respecto a la
base, gris para "no calculable", un solo eje por gráfico y tooltips en todas las marcas.

## Escalado a servidor

Docker Compose levanta panel, API y actualizador periódico. Para varios usuarios o grandes
volúmenes, sustituya SQLite por PostgreSQL (mismo esquema) y use un OSRM propio.
