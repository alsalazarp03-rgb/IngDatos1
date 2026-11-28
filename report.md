# Reporte del proyecto Ames — Ingeniería de Datos I

## 1. Identificación del proyecto

- **Curso:** Ingeniería de Datos I (Unidad 4)
- **Proyecto:** Integración ETL del conjunto de datos Ames Housing en Azure Data Factory (`salida.csv`)
- **Integrantes del equipo:** Jose Moncayo, Jorge Baena, Alex Salazar, Angel Nodarse, David Gomez
- **Fecha de entrega:** `[Completar]`
- **Repositorio:** `[Enlace al repositorio]`

---

## 2. Introducción y objetivo

> `[Pendiente completar por P5 / equipo una vez finalizada la integración completa]`

Construir un proceso ETL en **Azure Data Factory (ADF)** que integre por `PID` las fuentes del proyecto Ames —el archivo `AmesProperty.csv`, la base relacional PostgreSQL en Neon (`amesDB`) y las colecciones de MongoDB Atlas (`bsmt`, `garage`, `misc`, `pool`)— aplicando las reglas de limpieza, agregación y transformación requeridas para generar `out/salida.csv` con una fila por propiedad y los 81 campos en el orden y convención establecidos.

---

## 3. Fuentes de datos y exploración

### 3.1 Archivo Ames Property

El archivo [`sources/AmesProperty.csv`](sources/AmesProperty.csv) define el universo de propiedades del proyecto. El pipeline lo obtiene desde el repositorio del equipo con el linked service `ls_http_github` (`sources/AmesProperty.csv`) y lo copia como binario a `raw/ames/AmesProperty.csv` en el contenedor `raw` del storage `ames1`; el Data Flow de integración lee esa copia y hace `LEFT JOIN` desde ella hacia las demás fuentes (ver §4).

| Rasgo | Valor observado |
|---|---|
| Separador | `;` |
| Codificación | UTF-8 sin BOM |
| Fin de línea | CRLF (2.931 terminaciones para encabezado + 2.930 filas) |
| Encabezado | 19 columnas en la primera línea |
| Dimensiones | 2.930 filas × 19 columnas |
| `PID` | 2.930 valores únicos, 0 vacíos, 0 duplicados |
| Longitud de `PID` | 2.929 de 9 dígitos y 1 de 10 (`1007100110`) |
| `Lot Frontage` | 490 vacíos (16,72 %); mínimo 21, máximo 313, mediana 68 |
| `Year Remod/Add` | 1.569 vacíos (53,55 %); rango 1950–2010 |

Encabezado observado:

```text
PID;Lot Frontage;Lot Area;Street;Alley;Lot Shape;Land Contour;Utilities;Lot Config;Land Slope;Neighborhood;Condition 1;Condition 2;Bldg Type;House Style;Overall Qual;Overall Cond;Year Built;Year Remod/Add
```

| Columna del CSV | Campo en `salida.csv` | Tratamiento |
|---|---|---|
| `PID` | `PID` | Llave de integración; se conserva tal cual |
| `Lot Frontage` | `lot_frontage` | Vacíos → `0` |
| `Lot Area` | `lot_area` | Directo |
| `Street` | `street` | Directo |
| `Alley` | `alley` | Directo (`NA` ya viene como texto en la fuente) |
| `Lot Shape` | `lot_shape` | Codificado (`Reg`, `IR1`, `IR2`, `IR3`) |
| `Land Contour` | `land_contour` | Directo |
| `Utilities` | `utilities` | Directo |
| `Lot Config` | `lot_config` | Directo |
| `Land Slope` | `land_slope` | Directo |
| `Neighborhood` | `neighborhood` | Codificado (28 códigos) |
| `Condition 1` | `condition_1` | Codificado |
| `Condition 2` | `condition_2` | Codificado |
| `Bldg Type` | `bldg_type` | Directo |
| `House Style` | `house_style` | Directo |
| `Overall Qual` | `overall_qual` | Directo |
| `Overall Cond` | `overall_cond` | Directo |
| `Year Built` | `year_built` | Directo; respaldo de `year_remod_add` |
| `Year Remod/Add` | `year_remod_add` | Vacíos → `Year Built` |

**Hallazgos de calidad.** Los dos faltantes relevantes son `Lot Frontage` (490 filas, 16,72 %) y `Year Remod/Add` (1.569 filas, 53,55 %); ambos se tratan en el Data Flow (§5.4). No se encontraron espacios al inicio o al final de los valores, ni comillas dobles. El único valor con coma es `Condition 2 = "Near positive off-site feature--park, greenbelt, etc."` (4 filas) y se transforma a `PosN`, por lo que no introduce problemas de delimitación en `salida.csv`. El `PID 1007100110` tiene 10 dígitos en lugar de 9; se verificó que también aparece con ese valor en `test.bsmt.json`, `test.garage.json` y en `amesdbtemp`, por lo que se conserva sin corrección.

**Evidencia.** El perfilado es reproducible con:

```python
import pandas as pd
df = pd.read_csv("sources/AmesProperty.csv", sep=";", dtype=str, keep_default_na=False)
df.shape, df["PID"].nunique(), df["PID"].duplicated().sum(), (df["Lot Frontage"] == "").sum(), (df["Year Remod/Add"] == "").sum()
# ((2930, 19), 2930, 0, 490, 1569)
```

El notebook de validación confirma que `out/salida.csv` cubre exactamente los 2.930 `PID` del CSV: **0 faltantes y 0 adicionales**.

### 3.2 PostgreSQL en Neon

La fuente relacional se consultó directamente sobre la base **`amesDB`** alojada en Neon (esquema `public`, acceso de solo lectura `SELECT`). La definición estructural coincide con el esquema de referencia en [`sources/scriptAmesDB.sql`](sources/scriptAmesDB.sql) y [`sources/Modelos.pdf`](sources/Modelos.pdf).

#### Inventario y propósito de las tablas

| Tabla | Propósito | Llave declarada | Cardinalidad respecto a `PID` | Filas observadas | Llaves únicas observadas | Hallazgos de calidad | Campos que aporta a `salida.csv` |
|---|---|---|---|---:|---:|---|---|
| `amesdbtemp` | Atributos constructivos, de acabados, porches y calidad de cada propiedad | `pid` (PK) | `1:1` | 2.930 | 2.930 | 23 `NULL` en `"Mas Vnr Type"`, 23 `NULL` en `"Mas Vnr Area"`, 1 `NULL` en `electrical`; `"Central Air"` almacenado como `boolean` (`2734` `true`, `196` `false`) | 31 campos (incluyendo insumos de `Gr Liv Area`, calidades y códigos de zona/subclase) |
| `saleproperty` | Información transaccional de la venta de cada propiedad | `pid` (PK, FK → `amesdbtemp`) | `1:1` | 2.930 | 2.930 | `"Sale Type"` presenta espacio al final en `'WD '` (largo 3, `2.536` filas); `"Sale Date"` en formato `timestamp` | `Mo Sold`, `Yr Sold` (derivados de `"Sale Date"`), `Sale Type`, `Sale Condition`, `SalePrice` |
| `floordetail` | Detalle de habitaciones y baños desagregado por piso | `(pid, "Floor")` (PK, FK → `amesdbtemp`) | `1:N` | 4.182 | 2.930 | `1.678` propiedades tienen 1 piso y `1.252` tienen 2 pisos; requiere agregación previa por `pid` | `Bedroom`, `Full Bath`, `Half Bath` (sumados por `pid`) |
| `typequality` | Catálogo de códigos y descripciones de calidad (`Ex`, `Gd`, `TA`, `Fa`, `Po`) | `id` (PK) | `N:1` (catálogo) | 5 | 5 | Sin códigos huérfanos en `amesdbtemp` (`0` sin correspondencia) | Traduce `Exter Cond`, `Exter Qual`, `Heating QC`, `Kitchen Qual` |
| `mszoning` | Catálogo de clasificación de zonificación | `id` (PK) | `N:1` (catálogo) | 8 | 8 | Sin códigos huérfanos en `amesdbtemp` (`0` sin correspondencia) | Traduce `"MS Zoning"` |
| `mssubclass` | Catálogo de tipo de vivienda (`code` y `description`) | `code` (PK) | `N:1` (catálogo) | 16 | 16 | Sin códigos huérfanos en `amesdbtemp` (`0` sin correspondencia) | Referencia para `MS SubClass` |

#### Evidencia 1: Conteos y unicidad de llaves por tabla

Se verificó el volumen real de filas y la unicidad de las llaves primarias en las 6 tablas de `amesDB` (Figura 1). `amesdbtemp` y `saleproperty` mantienen exactamente 2.930 filas para 2.930 `pid` distintos, mientras que `floordetail` registra 4.182 filas sobre los mismos 2.930 `pid`.

![Figura 1. Conteo de filas y llaves únicas en las seis tablas de Neon](ss_sql/1_estructura_conteo.png)

*Figura 1. Consulta y resultado de conteo de filas y llaves únicas en pgAdmin sobre `amesDB` (28/11/2026).*

#### Evidencia 2: Cardinalidad `1:N` en `floordetail` y verificación de agregación

Para comprobar la multiplicidad de `floordetail` respecto a `pid`, se agrupó por propiedad (Figura 2): **1.678** propiedades tienen 1 registro (1 piso) y **1.252** propiedades tienen 2 registros (2 pisos), totalizando $1678 + 2 \times 1252 = 4182$ filas. Un `JOIN` directo sin agregación previa duplicaría esas 1.252 propiedades en la salida.

![Figura 2. Distribución de pisos por PID en floordetail](ss_sql/2a_cardinalidad.png)

*Figura 2. Distribución de registros por `pid` en `public.floordetail` (28/11/2026).*

Adicionalmente, se tomó una muestra de tres `PID` (`526351010`, `527105010` y `527163010`) comparando sus registros individuales por piso (Figura 3) contra el resultado agregado mediante `SUM` (Figura 4):

- `526351010` (1 piso): `(3, 1, 1)` → agregado `(3, 1, 1)`.
- `527105010` (2 pisos): piso 1 `(1, 0, 1)` + piso 2 `(2, 2, 0)` → agregado `(3, 2, 1)`.
- `527163010` (2 pisos): piso 1 `(0, 1, 1)` + piso 2 `(3, 1, 0)` → agregado `(3, 2, 1)`.

![Figura 3. Muestra de detalle por piso antes de agregar en floordetail](ss_sql/comparacion_2_cardinalidad.png)

*Figura 3. Registros individuales por piso para tres `PID` de muestra antes de agregar (28/11/2026).*

![Figura 4. Muestra agregada por PID en floordetail mediante SUM](ss_sql/2_cardinalidad.png)

*Figura 4. Resultado agregado por `pid` (`bedroom`, `full_bath`, `half_bath`) para los mismos tres `PID` (28/11/2026).*

#### Evidencia 3: Valores `NULL`, tipos especiales y espacios en texto

En `amesdbtemp` se comprobó que `pid` y las tres áreas de piso (`"1st Flr SF"`, `"2nd Flr SF"`, `"Low Qual Fin SF"`) tienen `0` valores `NULL`, pero existen `23` `NULL` en `"Mas Vnr Type"`, `23` `NULL` en `"Mas Vnr Area"` y `1` `NULL` en `electrical` (Figura 5). También se confirmó que `"Central Air"` es booleano (`2.734` `true` y `196` `false`), por lo que debe transformarse explícitamente a texto al generar `salida.csv`.

![Figura 5. Conteo de valores NULL y distribución de Central Air en amesdbtemp](ss_sql/5_valores_null.png)

*Figura 5. Verificación de nulos en `amesdbtemp` y distribución de `"Central Air"` (28/11/2026).*

En `saleproperty` se detectó que el valor `'WD '` en `"Sale Type"` (presente en `2.536` de las `2.930` filas) tiene longitud `3` por un espacio final (Figura 6), lo que exige aplicar `trim()` en el ETL para evitar advertencias de espacios circundantes.

![Figura 6. Distribución y longitud de valores en Sale Type de saleproperty](ss_sql/3_calidad_datos.png)

*Figura 6. Distribución de `"Sale Type"` y detección de espacio final en `'WD '` (28/11/2026).*

#### Evidencia 4: Integridad referencial con catálogos

Se verificó mediante `LEFT JOIN` que las cuatro llaves foráneas hacia `typequality`, la llave hacia `mszoning` y la llave hacia `mssubclass` en `amesdbtemp` tienen **0** registros sin correspondencia (Figura 7).

![Figura 7. Validación de integridad de códigos hacia tablas catálogo](ss_sql/4_validacion_en_un.png)

*Figura 7. Verificación de registros sin correspondencia entre `amesdbtemp` y los catálogos `typequality`, `mszoning` y `mssubclass` (28/11/2026).*

> **Pendiente en exploración relacional:** adjuntar captura del resultado de `information_schema.columns` si se requiere mostrar la tabla de tipos en el anexo.

### 3.3 MongoDB Atlas

> `[Pendiente completar por P4]`

### 3.4 Síntesis de la exploración

> `[Pendiente consolidar CSV + PostgreSQL + MongoDB al completar §3.1 y §3.3]`

---

## 4. Diseño de la integración

> `[Pendiente completar por P1]`

---

## 5. Transformaciones

### 5.1 Área habitable

> `[Regla definida: Gr Liv Area = 1st Flr SF + 2nd Flr SF + Low Qual Fin SF desde amesdbtemp (0 nulos verificados en Figura 5). Pendiente evidencia de expresión y comprobación por fila en ADF.]`

### 5.2 Habitaciones y baños

Se agrega `public.floordetail` por `pid` sumando `bedrooms`, `"Full Bath"` y `"Half Bath"` antes de unirlo con la tabla base, reduciendo de **4.182** filas a **2.930** filas únicas por propiedad (verificado en las Figuras 1, 2, 3 y 4). `[Pendiente captura del Aggregate en ADF Data Flow y validación contra salida.csv.]`

### 5.3 Fecha de venta

> `[Regla definida: extraer mes (Mo Sold) y año (Yr Sold) desde "Sale Date" (timestamp) en public.saleproperty. Pendiente evidencia de expresión en ADF y comprobación por PID.]`

### 5.4 Fecha de remodelación

`Year Remod/Add` solo existe en `AmesProperty.csv`; no está en `amesdbtemp` ni en las demás tablas de Neon. La columna está presente, pero **1.569 de las 2.930 propiedades (53,55 %)** no registran año de remodelación; las 1.361 restantes traen un valor entre 1950 y 2010. La regla aplicada en el Data Flow sustituye el valor ausente por `Year Built`:

```text
year_remod_add = iifNull({Year Remod/Add}, {Year Built})
```

(`pipelines/dataflow/df_ames_integracion.json`, línea 308.)

| Situación | Filas | Resultado en `salida.csv` |
|---|---:|---|
| `Year Remod/Add` original presente | 1.361 | Se conserva el valor original |
| `Year Remod/Add` vacío | 1.569 | Se sustituye por `Year Built` |
| Total | 2.930 | 0 vacíos, 0 nulos, 0 marcadores `0` |

**Comprobación por `PID`.** Se aplicó la regla a cada fila del CSV y se comparó con `out/salida.csv`: **0 discrepancias** en 2.930 `PID`. Las 1.569 sustituciones corresponden exactamente a las filas con el campo vacío y, en las 1.569, el resultado es igual a `Year Built` (0 excepciones). El notebook de validación reporta `Year Remod Add contra la fuente` con **0 diferencias** y `Year Remod Add sin marcador 0` como **APROBADO**.

**Hallazgo de calidad.** El `PID 907194160` registra `Year Built = 2002` y `Year Remod/Add = 2001`: la remodelación es anterior a la construcción. Es un valor original de la fuente y se conserva sin corrección; se documenta para no confundirlo con un error de la sustitución.

### 5.5 Variables de calidad y catálogos

Las variables de calidad de `amesdbtemp` (`Exter Cond`, `Exter Qual`, `Heating QC`, `Kitchen Qual`) y la zonificación (`MS Zoning`) se almacenan como identificadores numéricos. El Data Flow las traduce con dos cachés de catálogo (`typequality` y `mszoning`) y conserva el código en la salida:

```text
exter_cond    = cacheTypeQuality#lookup({Exter Cond}).code
exter_qual    = cacheTypeQuality#lookup({Exter Qual}).code
heating_QC    = cacheTypeQuality#lookup({Heating QC}).code
kitchen_qual  = cacheTypeQuality#lookup({Kitchen Qual}).code
MS_zoning     = cacheMsZoning#lookup({MS Zoning}).code
central_air   = iif({Central Air}, 'Y', 'N')
```

(`pipelines/dataflow/df_ames_integracion.json`, líneas 336–341.)

| Catálogo | Filas | Llave de unión | Campo de salida |
|---|---:|---|---|
| `typequality` | 5 | `id` (1–5) | `code`: `Ex`, `Gd`, `TA`, `Fa`, `Po` |
| `mszoning` | 8 | `id` (1–8) | `code`: `A (agr)`, `C (all)`, `FV`, `I (all)`, `RH`, `RL`, `RP`, `RM` |
| `mssubclass` | 16 | `code` (20–190) | No se usa como lookup: `MS SubClass` se conserva numérico |

La integridad referencial ya se había verificado en Neon (Figura 7): **0** registros de `amesdbtemp` sin correspondencia en `typequality`, `mszoning` o `mssubclass`. La validación por `PID` sobre `out/salida.csv` confirma **0 discrepancias** en los cuatro campos de calidad y en `MS_zoning` (2.930 filas). El notebook reporta `Códigos de calidad derivados de TypeQuality` con **0 diferencias**.

| Campo | Distribución observada en `salida.csv` |
|---|---|
| `exter_qual` | TA 1.799; Gd 989; Ex 107; Fa 35 |
| `exter_cond` | TA 2.549; Gd 299; Fa 67; Ex 12; Po 3 |
| `heating_QC` | Ex 1.495; TA 864; Gd 476; Fa 92; Po 3 |
| `kitchen_qual` | TA 1.494; Gd 1.160; Ex 205; Fa 70; Po 1 |
| `MS_zoning` | RL 2.273; RM 462; FV 139; RH 27; C (all) 25; I (all) 2; A (agr) 2 |
| `central_air` | Y 2.734; N 196 |

`MS SubClass` se conserva como código numérico (20, 30, …, 190) porque así lo exige el contrato de 81 campos; el catálogo `mssubclass` queda como referencia de descripción y no se une a la salida. La conversión de `Central Air` de `boolean` a `Y`/`N` se aplica a las 2.930 filas y coincide con la distribución observada en Neon (2.734 `true` y 196 `false`, Figura 5).

### 5.6 Datos ausentes de MongoDB

> `[Pendiente completar por P4]`

### 5.7 Transformaciones opcionales

El equipo decidió **aplicar la conversión a códigos** en las tres variables opcionales: `Neighborhood`, `Condition 1`/`Condition 2` y `Lot Shape`. La conversión se implementó con expresiones `case(...)` en `drvAmesCsv` (`pipelines/dataflow/df_ames_integracion.json`, líneas 309–312) y se validó por `PID` contra el CSV: **0 discrepancias** y **0 valores sin codificar** en `salida.csv`. Los valores que ya venían codificados en la fuente (`Norm`, `Feedr`, `Artery`, `RRAn`, `PosN`, `PosA`, `RRAe`, `RRNn`, `RRNe`) se conservan, porque el `case` devuelve el valor original cuando no coincide con ningún nombre completo.

**`Neighborhood` (28 valores → 28 códigos):**

| Valor original | Código | Filas |
|---|---|---:|
| North Ames | Names | 443 |
| College Creek | CollgCr | 267 |
| Old Town | OldTown | 239 |
| Edwards | Edwards | 194 |
| Somerset | Somerst | 182 |
| Northridge Heights | NridgHt | 166 |
| Gilbert | Gilbert | 165 |
| Sawyer | Sawyer | 151 |
| Northwest Ames | NWAmes | 131 |
| Sawyer West | SawyerW | 125 |
| Mitchell | Mitchel | 114 |
| Brookside | BrkSide | 108 |
| Crawford | Crawfor | 103 |
| Iowa DOT and Rail Road | IDOTRR | 93 |
| Timberland | Timber | 72 |
| Northridge | NoRidge | 71 |
| Stone Brook | StoneBr | 51 |
| South & West of Iowa State University | SWISU | 48 |
| Clear Creek | ClearCr | 44 |
| Meadow Village | MeadowV | 37 |
| Briardale | BrDale | 30 |
| Bloomington Heights | Blmngtn | 28 |
| Veenker | Veenker | 24 |
| Northpark Villa | NPkVill | 23 |
| Bluestem | Blueste | 10 |
| Greens | Greens | 8 |
| GrnHill | GrnHill | 2 |
| Landmrk | Landmrk | 1 |

Cobertura: **28/28**, 0 valores sin mapear.

**`Condition 1` (9 valores):**

| Valor en el CSV | Código | Filas | ¿Requiere traducción? |
|---|---|---:|---|
| Norm | Norm | 2.522 | No (ya era código) |
| Adjacent to feeder street | Feedr | 164 | Sí |
| Adjacent to arterial street | Artery | 92 | Sí |
| RRAn | RRAn | 50 | No |
| PosN | PosN | 39 | No |
| Adjacent to East-West Railroad | RRAe | 28 | Sí |
| PosA | PosA | 20 | No |
| RRNn | RRNn | 9 | No |
| RRNe | RRNe | 6 | No |

**`Condition 2` (8 valores):**

| Valor en el CSV | Código | Filas | ¿Requiere traducción? |
|---|---|---:|---|
| Normal | Norm | 2.900 | Sí |
| Feedr | Feedr | 13 | No |
| Artery | Artery | 5 | No |
| PosA | PosA | 4 | No |
| Near positive off-site feature--park, greenbelt, etc. | PosN | 4 | Sí |
| Within 200' of North-South Railroad | RRNn | 2 | Sí |
| RRAe | RRAe | 1 | No |
| Adjacent to North-South Railroad | RRAn | 1 | Sí |

**`Lot Shape` (4 valores):**

| Valor original | Código | Filas |
|---|---|---:|
| Regular | Reg | 1.859 |
| Slightly irregular | IR1 | 979 |
| Moderately Irregular | IR2 | 76 |
| Irregular | IR3 | 16 |

**Comprobación por `PID`.** Se aplicó cada tabla de correspondencia a los valores del CSV y se comparó con `out/salida.csv`: **0 discrepancias** en las cuatro columnas (`neighborhood`, `condition_1`, `condition_2`, `lot_shape`) sobre 2.930 `PID`. En la salida no queda ningún nombre completo de vecindario ni de condición; todas las filas usan los códigos de las tablas anteriores. El notebook de validación reporta las pruebas `Opcional: Neighborhood`, `Opcional: Condition 1`, `Opcional: Condition 2` y `Opcional: Lot Shape` como **APROBADAS**.

---

## 6. Implementación en Azure Data Factory

> `[Pendiente completar por P1]`

---

## 7. Validación de salida.csv

> `[Pendiente completar por P5 tras ejecutar notebooks/validar_salida_ames.ipynb sobre out/salida.csv]`

---

## 8. Tecnologías utilizadas

> `[Pendiente completar por P5 / equipo]`

---

## 9. Resultados, limitaciones y reproducibilidad

> `[Pendiente completar por P5 / equipo]`

---

## 10. Conclusiones y lecciones aprendidas

> `[Pendiente completar por P5 / equipo]`

---

## 11. Referencias y anexos

> `[Pendiente completar]`
