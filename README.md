# Proyecto Ames de Ingeniería de Datos I

Proceso ETL en **Azure Data Factory** que integra por `PID` un archivo CSV, una base PostgreSQL en Neon y cuatro colecciones de MongoDB Atlas, y produce [`out/salida.csv`](out/salida.csv): una fila por cada una de las 2.930 propiedades del conjunto Ames, con los 81 campos del enunciado en `snake_case`.

Proyecto de la Unidad 4 del curso Ingeniería de Datos I, creado a partir del [repositorio template](https://github.com/angievig/ETLIngenieriaDatos1) del curso.

## Información del equipo

- **Nombre del equipo:** `[Completar]`
- **Estado del proyecto:** Finalizado

| Integrante | Usuario de GitHub |
|---|---|
| Jose Moncayo | `@[usuario]` |
| Jorge Baena | `@[usuario]` |
| Alex Salazar | `@[usuario]` |
| Angel Nodarse | `@[usuario]` |
| David Gomez | `davidgom1122` |

## Resultado

| Comprobación | Resultado |
|---|---|
| Ejecución de `pl_ames_etl` | *Succeeded* el 28/11/2026 (run ID `4464789c-231e-401c-97c3-ead92123d28e`, 4 min 11 s) |
| Dimensiones de `salida.csv` | 2.930 filas × 81 columnas |
| `PID` | Únicos; exactamente los 2.930 del CSV base |
| Encabezados | `snake_case`, en el orden del enunciado; `PID`, `MS` y `QC` en mayúsculas |
| Faltantes | Solo `NA` en cualitativos y `0` en numéricos |
| Notebook de validación | 28 pruebas aprobadas, 0 errores |
| Comparación con las fuentes | 0 diferencias por `PID` en los 81 campos |

## Fuentes y tecnologías

| Componente | Uso en el proyecto |
|---|---|
| `sources/AmesProperty.csv` | Fuente CSV; define el universo de 2.930 `PID` |
| PostgreSQL en Neon | Tablas `amesdbtemp`, `saleproperty`, `floordetail` y los catálogos `typequality`, `mszoning` y `mssubclass` |
| MongoDB Atlas | Colecciones `garage`, `pool`, `bsmt` y `misc` |
| Azure Data Factory y Blob Storage | Orquestación del ETL; zona `raw` y salida `out` |
| Jupyter y Python (pandas) | Perfilado de fuentes y validación de `salida.csv` |

## Estructura del repositorio

| Ruta | Contenido |
|---|---|
| `sources/` | Fuentes originales: CSV, scripts SQL de Neon y exportaciones JSON de MongoDB |
| `pipelines/` | Exportación JSON de ADF (linked services, datasets, pipelines y Data Flow) y su [índice](pipelines/pipelines.md) |
| `out/` | `salida.csv` y su [descripción](out/out.md) con el diccionario de los 81 campos |
| `notebooks/` | Notebook de validación ejecutado y `verificacion_complementaria.py` |
| `ss_adf/`, `ss_sql/` | Capturas de evidencia de ADF y de las consultas en Neon |
| `docs/` | Guías del curso para el reporte y la presentación |
| `report.md` | Reporte del proyecto |

## Entregables

- [Reporte del proyecto](report.md)
- [Documentación del pipeline](pipelines/pipelines.md)
- Archivo final [`out/salida.csv`](out/salida.csv) y su [descripción](out/out.md)
- [Notebook de validación](notebooks/validar_salida_ames.ipynb) y [verificación complementaria](notebooks/verificacion_complementaria.py)
- Evidencias: [capturas de ADF](ss_adf/README.md) y [consultas en Neon](ss_sql/)

## Cómo reproducir

1. En ADF Studio, ejecutar `pl_ames_etl` con *Add trigger → Trigger now* y descargar `out/salida/salida.csv` de la cuenta de almacenamiento a `out/salida.csv`.
2. Validar la salida desde la raíz del repositorio (no requiere credenciales):

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install pandas jupyter
jupyter nbconvert --to notebook --execute --inplace notebooks/validar_salida_ames.ipynb
python notebooks/verificacion_complementaria.py
```

## Guías disponibles

- [Preparación del reporte](docs/GUIA_PREPARACION_REPORTE.md)
- [Preparación de la presentación](docs/GUIA_PREPARACION_PRESENTACION.md)
- [Uso del notebook de validación](notebooks/GUIA_USO_VALIDACION_SALIDA.md)

## Seguridad

Nunca incluyan en el repositorio:

- contraseñas o tokens;
- cadenas de conexión de Neon, MongoDB Atlas o Azure con credenciales;
- archivos `.env` con valores reales;
- capturas de pantalla con información de acceso;
- rutas personales innecesarias.

El 28/11/2026 se revisaron los archivos versionados, el historial de Git y las capturas sin encontrar credenciales (sección 9.6 del reporte). Las contraseñas de los linked services quedan cifradas dentro de ADF. Si una credencial se publica accidentalmente, debe cambiarse o revocarse de inmediato: borrarla del archivo no la elimina del historial.

## Licencia

Consulte el archivo [LICENSE](LICENSE).
