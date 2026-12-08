# InmoIntel — Inteligencia y análisis financiero inmobiliario (Toledo y alrededores)

Aplicación local para detectar oportunidades de inversión en alquiler: recopila anuncios y
subastas, los cruza con fuentes oficiales, estima alquiler y valor por comparables, construye
un modelo financiero completo por inmueble y los clasifica **sin descartar ninguno** por su
estado, ocupación, riesgo o rentabilidad. La decisión es siempre suya.

> **Cobertura.** El programa nunca afirma haber rastreado todo el mercado. Los portales
> (Idealista, Fotocasa, Pisos.com…) y los comercializadores bancarios no ofrecen API pública
> abierta: se incorporan con la API oficial de Idealista (si se la conceden) o mediante
> importación asistida (CSV, fichas guardadas). Cada búsqueda incluye un informe de cobertura.

## Instalación (en su ordenador, sin servicios de pago)

Requisitos: Python 3.11 o superior.

- **Windows:** doble clic en `iniciar.bat`.
- **Linux/macOS:** `./iniciar.sh`.

La primera vez se crea un entorno virtual y se instalan las dependencias. El panel se abre en
el navegador (http://localhost:8501). Alternativa con Docker: `docker compose up`.

Configuración opcional:

1. `cp .env.example .env` y rellene solo lo que use (Idealista, Telegram, correo).
2. Para cambiar supuestos (fiscalidad, costes, pesos, radio…), cree `config/local.yaml` con las
   claves de `config/default.yaml` que quiera modificar.

## Uso rápido

1. **Actualizar fuentes** (botón del panel o `python -m inmointel update`): descarga INE,
   anuncios de subasta del BOE (datos abiertos), consulta Idealista si hay credenciales e
   importa lo que haya en `data/import/`.
2. **Buscar**: el único dato obligatorio es el precio máximo. Por defecto: Toledo + 35 km.
3. Revise la tabla (ordenable, filtrable y siempre recuperable íntegra), las clasificaciones
   alternativas, la ficha financiera de cada inmueble, los mapas y el informe de cobertura.
4. Exporte a Excel/CSV.

Línea de comandos:

```bash
python -m inmointel search --max-price 100000
```

```bash
python -m inmointel search --max-price 100000 --radius 35 --ltv 0.7 --rate 0.03 --term 25 --target-yield 0.06 --excel
```

```bash
python -m inmointel update --loop --max-price 100000
```

Otros comandos: `sources` (catálogo de fuentes), `template` (plantillas CSV), `boe-links`
(búsquedas del Portal de Subastas), `backup`. API REST: `uvicorn inmointel.api:app`.

## Qué calcula

- **Identificación y características**, diferenciando dato *observado* (fuente oficial),
  *declarado* (anunciante), *inferido* (texto), *estimado* (modelo), *supuesto* (configuración)
  o *desconocido*.
- **Circunstancias especiales** detectadas y cuantificadas: ocupación, inquilinos, falta de
  posesión, reforma, activo bancario, subasta, cargas, nuda propiedad, proindiviso, sin
  ascensor, no visitable, problemas registrales/urbanísticos, limitaciones de financiación,
  cambio de uso.
- **Alquiler**: comparables ponderados, mediana y percentiles, dispersión, número de
  comparables, confianza; escenarios conservador/central/optimista; oferta, tiempo de
  comercialización; referencias de contratos (precio efectivo) cuando se importan.
- **Valor de mercado**, descuento aparente y **descuento ajustado** por reforma, posesión,
  riesgos y coste temporal del capital.
- **Modelo financiero** (simulación mensual a 20 años): ITP/IVA/AJD según provincia, notaría,
  registro, gestoría, tasación, reforma, mobiliario, costes jurídicos y de posesión,
  contingencias; gastos recurrentes; hipoteca separando intereses y principal; IRPF
  (reducción por alquiler de vivienda, amortización, límite de intereses+conservación) o
  Impuesto sobre Sociedades; rentabilidades bruta/neta antes y después de impuestos, cash
  flow, cash-on-cash, ROIC, TIR, VAN, DSCR, recuperación, ocupación de equilibrio, alquiler
  mínimo, precio máximo para la rentabilidad objetivo, patrimonio neto y rentabilidad total a
  1, 5, 10 y 20 años; contado vs financiado; persona física vs sociedad.
- **Sensibilidad** (alquiler −10/−20/−30 %, reforma, tipos, desocupación, impagos, derramas,
  caída de valor, retraso de posesión, cambios fiscales), escenarios pesimista/central/
  optimista y **Monte Carlo** solo cuando hay comparables suficientes.
- **Ineficiencias**: precio bajo comparables, anuncios antiguos, bajadas sucesivas, mismo
  inmueble con precios distintos en varias fuentes, comercialización deficiente, activos
  bancarios, valor creado por reforma, alquiler por habitaciones, zonas con alta relación
  alquiler/precio, problemas solucionables.
- **Puntuación 0-100** con pesos modificables (por defecto 25/20/15/15/10/10/5) y
  clasificaciones independientes. Una puntuación nunca elimina resultados; si faltan datos
  se marca como provisional o no calculable.
- **Histórico y alertas** (Telegram/correo): nuevos, bajadas/subidas, retiradas (que no se
  interpretan como venta), reapariciones, cambios de descripción y de situación.
- **Auditoría**: informe de cobertura, validación retrospectiva (leave-one-out) del modelo de
  comparables, registro de actividad (`data/inmointel.log`), copias de seguridad automáticas.

## Documentación

- `docs/FUENTES.md` — investigación de fuentes (fase 1): qué es accesible, cómo y por qué.
- `docs/ARQUITECTURA.md` — módulos, base de datos, metodología y supuestos.
- `data/import/README.md` — cómo incorporar datos de fuentes no automáticas.

## Pruebas

```bash
python -m pytest
```

## Aviso

Las estimaciones dependen de los datos disponibles y de supuestos editables. Los parámetros
fiscales se revisaron el 2026-12-08; confírmelos con un asesor antes de cada operación. Esta
herramienta no constituye asesoramiento jurídico, fiscal ni financiero.
