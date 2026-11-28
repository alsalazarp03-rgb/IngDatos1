# Evidencias de Azure Data Factory

Capturas tomadas el 28/11/2026 en la factoría `adf-ames-icesi` (North Central US). Las de monitoreo corresponden a la ejecución de `pl_ames_etl` del 28/11/2026 a las 10:49 (Pipeline run ID `4464789c-231e-401c-97c3-ead92123d28e`). Ninguna captura muestra contraseñas ni cadenas de conexión.

| Figura | Archivo | Qué demuestra | Sección del reporte |
|---|---|---|---|
| 1 | `01_pipeline_maestro.png` | Pipeline maestro `pl_ames_etl`: la ingesta del CSV (`pl_ingesta_csv_raw`) y la copia de MongoDB (`pl_copia_mongo_raw`) corren en paralelo; el Data Flow solo arranca cuando ambas terminan con éxito. | 6 |
| 2 | `02_dataflow_general.png` | Data Flow `df_ames_integracion`: 10 fuentes, 2 caches de catálogos (TypeQuality y MS Zoning), agregación de FloorDetail y 7 uniones sobre `PID` hasta `sinkSalida`. | 6 |
| 3 | `03_year_remod_drvAmesCsv.png` | `year_remod_add = iifNull({Year Remod/Add}, {Year Built})`; `lot_frontage` faltante pasa a 0; transformaciones opcionales de Neighborhood, Condition 1, Condition 2 y Lot Shape con `case()`. | 5 |
| 4 | `04_gr_liv_area.png` | `gr_liv_area = 1st Flr SF + 2nd Flr SF + Low Qual Fin SF` (cada término con `iifNull(…, 0)`). | 5 |
| 5 | `05_calidad_drvAmesDb.png` | Variables de calidad: el código numérico de `amesdbtemp` se reemplaza por el código de `typequality` con un lookup en cache; MS Zoning igual con `mszoning`; Central Air pasa de booleano a `Y`/`N`. | 5 |
| 6 | `06_mo_yr_sold_drvSale.png` | `mo_sold = month({Sale Date})` y `yr_sold = year({Sale Date})`; `trim()` en Sale Type y Sale Condition. | 5 |
| 7 | `07_floordetail_aggregate.png` | FloorDetail agrupado por `pid` con `sum()` de bedrooms, Full Bath y Half Bath (faltantes a 0 antes de sumar). | 4 y 5 |
| 8 | `08_joins_left_outer.png` | Uniones *left outer* sobre `PID` (ejemplos `jDb` y `jFloor`): se conservan todas las propiedades del CSV base. Las otras 5 uniones usan la misma configuración. | 6 |
| 9 | `09_nulos_mongo_NA_0.png` | Tratamiento de MongoDB después de las uniones: campos cualitativos sin documento quedan en `'NA'` y numéricos en `0`. | 5 |
| 10 | `10_sink_salida.png` | Sink: un solo archivo `salida.csv` y limpieza de la carpeta antes de escribir. ADF advierte que la partición única es más lenta; se acepta para obtener un único archivo. | 6 |
| 11 | `11_linked_services.png` | Los 4 linked services: Blob Storage, HTTP (GitHub), MongoDB Atlas y Azure Database for PostgreSQL (Neon), sin parámetros sensibles. | 6 |
| 12 | `12_monitoreo_pipeline.png` | Ejecución del 28/11/2026: las 3 actividades de `pl_ames_etl` terminaron en *Succeeded* (Data Flow: 3 min 32 s). | 6 y 7 |
| 13 | `13_monitoreo_dataflow_sinks.png` | `sinkSalida` escribió 2.930 filas; los caches cargaron 5 códigos de calidad y 8 de zonificación. | 7 |
| 14 | `14_aggfloor_filas_monitoreo.png` | `aggFloor` produjo 2.930 filas, una por `PID`, a partir de las 4.182 filas de `floordetail` (conteo de la Figura 1 del reporte). | 4 y 7 |
| 15 | `15_monitoreo_copia_mongo.png` | `pl_copia_mongo_raw`: un ForEach con 4 copias exitosas, una por colección. | 6 |
| 16 | `16_filas_copiadas_mongo.png` | Filas leídas = filas escritas por colección: garage 2.773, pool 13, bsmt 2.851 y misc 106. | 3.3 y 6 |

## Resultado de la validación de salida.csv

Notebook `notebooks/validar_salida_ames.ipynb`, convención `snake_case`, ejecutado el 28/11/2026 sobre la salida de la ejecución anterior: 28 pruebas aprobadas, 0 errores.

| Criterio | Resultado observado | Estado |
|---|---|---|
| 1. Dimensiones | 2.930 filas × 81 columnas; 0 PID inválidos o duplicados; 0 PID faltantes o adicionales frente al CSV base | Aprobado |
| 2. Ausencia de nulos | Solo `NA` en cualitativos y valores numéricos (incluido 0) en numéricos; sin espacios sobrantes | Aprobado |
| 3. Nombres de columnas | Los 81 encabezados coinciden en nombre y orden; sin duplicados ni espacios | Aprobado |
| 4. Transformaciones obligatorias | 0 diferencias en Gr Liv Area, Year Remod/Add, sumas de FloorDetail, Mo Sold y Yr Sold | Aprobado |
| 5. Transformaciones opcionales | Neighborhood, Condition 1, Condition 2 y Lot Shape usan los códigos definidos | Aprobado |
| 6. Variables de calidad | 0 diferencias en Exter Cond, Exter Qual, Heating QC y Kitchen Qual | Aprobado |
| 7. Extracción de MongoDB | garage 2.773, pool 13, bsmt 2.851 y misc 106 documentos sin PID duplicados; 0 diferencias por campo | Aprobado |

## Problemas encontrados y decisiones

- **Región de Azure:** la suscripción de estudiante bloquea East US para crear recursos (`RequestDisallowedByAzure`); el Storage y la factoría se crearon en North Central US.
- **Neon:** el endpoint con *pooler* (PgBouncer) rompe las sentencias preparadas del conector; se usa el endpoint directo.
- **MongoDB en Data Flow:** Mapping Data Flows no lee MongoDB Atlas directamente; las colecciones se copian primero a `raw/mongo/*.csv` con una actividad Copy.
- **Tipos de MongoDB:** el conector devuelve los enteros largos como `{"$numberLong": "…"}`; el mapeo de la copia lee `$['PID']['$numberLong']` y lo mismo para los campos numéricos.
- **Sink CSV de la copia:** el conector exige `quoteAllText = true`.
- **Parámetro del ForEach:** al llamarse desde el pipeline maestro, la lista de colecciones llega como texto; se convierte con `@json(string(...))`.
- **Nombres de columnas:** ADF no distingue mayúsculas y minúsculas, así que una columna derivada no puede llamarse igual que una existente cambiando solo la capitalización (por eso `neighborhood_cod` como paso intermedio).
