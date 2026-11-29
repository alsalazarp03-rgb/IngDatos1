# Pipeline de Azure Data Factory

Esta carpeta es la exportación de la factoría `adf-ames-icesi`, conectada al repositorio por la integración Git de ADF (rama `main`, carpeta `pipelines/`). ADF escribe estos JSON al guardar, así que los cambios se hacen desde ADF Studio y no editando los archivos a mano. El diseño y las decisiones se explican en las secciones 4 a 6 del [reporte](../report.md).

## Orden de ejecución

`pl_ames_etl` es el pipeline maestro:

1. En paralelo: `run_ingesta_csv` ejecuta `pl_ingesta_csv_raw`, y `run_copia_mongo` ejecuta `pl_copia_mongo_raw`.
2. Solo si ambas terminan en *Succeeded*: `df_integracion_salida` ejecuta el Data Flow `df_ames_integracion`, que escribe `out/salida/salida.csv`.

## Contenido

| Carpeta | Archivo | Qué es |
|---|---|---|
| `pipeline/` | `pl_ames_etl.json` | Pipeline maestro; pasa a cada fuente y al sink del Data Flow sus parámetros de dataset |
| | `pl_ingesta_csv_raw.json` | Copia binaria de `sources/AmesProperty.csv` desde GitHub a `raw/ames/` |
| | `pl_copia_mongo_raw.json` | ForEach que copia `garage`, `pool`, `bsmt` y `misc` a `raw/mongo/<coleccion>.csv`; el mapeo de campos de cada colección está en el parámetro `colecciones` |
| `dataflow/` | `df_ames_integracion.json` | 10 fuentes, cachés de catálogos, `aggFloor`, 7 uniones *left outer* sobre `PID`, `drvNulosMongo`, `selSalida` (81 campos en orden) y `sinkSalida` |
| `linkedService/` | `ls_http_github.json`, `ls_blob_ames1.json`, `ls_neon_amesdb.json`, `ls_mongo_atlas.json` | Conexiones a GitHub, Blob Storage, Neon y MongoDB Atlas; las contraseñas quedan cifradas en ADF (`encryptedCredential`) y no están en estos archivos |
| `dataset/` | `ds_http_ames_csv.json`, `ds_blob_raw_ames_csv.json` | CSV de origen (HTTP) y su copia binaria en `raw` |
| | `ds_neon_tabla.json` | Tabla de Neon, parámetro `tabla` |
| | `ds_mongo_coleccion.json` | Colección de MongoDB Atlas, parámetro `coleccion` |
| | `ds_blob_csv.json` | Texto delimitado en Blob, parámetros `contenedor`, `carpeta`, `archivo` y `delimitador`; lo usan el CSV base, las copias de MongoDB y la salida |
| | `ds_blob_json.json` | Sin uso; quedó de una versión anterior que exportaba MongoDB a JSON |
| `factory/` | `adf-ames-icesi.json` | Definición de la factoría (región North Central US) |
| — | `publish_config.json` | Rama de publicación de ADF (`adf_publish`) |

## Ejecución

En ADF Studio, abrir `pl_ames_etl` y elegir *Add trigger → Trigger now*. La ejecución de referencia (28/11/2026, run ID `4464789c-231e-401c-97c3-ead92123d28e`) tardó 4 min 11 s. La validación de la salida se describe en [`../notebooks/`](../notebooks/) y en la sección 7 del reporte.
