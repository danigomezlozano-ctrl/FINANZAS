# Carpeta de importación

| Qué | Dónde | Cómo |
|---|---|---|
| Anuncios (portales, agencias, bancos, manual) | `*.csv` / `*.xlsx` aquí | Plantilla: `python -m inmointel template`. Si el nombre del fichero contiene `alquiler`, las filas sin columna `operacion` se tratan como alquiler. |
| Fichas web guardadas | `html/` | Ctrl+S en el navegador sobre la ficha del anuncio. |
| Portal de Subastas del BOE | `boe/` | `python -m inmointel boe-links` → abra la búsqueda, guarde el listado y las fichas (pestañas *Información general* y *Lotes*). |
| Referencias oficiales | `referencias_mercado.csv` | Columnas `tipo,municipio,barrio,valor,unidad,periodo,fuente`. Tipos: `alquiler_efectivo_m2`, `venta_efectiva_m2`, `venta_tasacion_m2`, `paro`, `alquiler_supuesto_m2`, `riesgo_inundacion`, `infraestructura`. |

Los ficheros de esta carpeta no se suben a Git.
