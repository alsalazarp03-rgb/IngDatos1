# Reporte del proyecto Ames — Ingeniería de Datos I

## 1. Identificación del proyecto

- **Curso:** Ingeniería de Datos I (Unidad 4)
- **Proyecto:** Integración ETL del conjunto de datos Ames Housing en Azure Data Factory (`salida.csv`)
- **Integrantes del equipo:** Jose Moncayo, Jorge Baena, Alex Salazar, Angel Nodarse, David Gomez
- **Fecha de entrega:** `[Completar]`
- **Repositorio:** https://github.com/davidgom1122/IngDatos1

---

## 2. Introducción y objetivo

Los datos de las 2.930 propiedades vendidas en Ames (Iowa) entre 2006 y 2010 [1] están repartidos en tres tecnologías. Los atributos del lote y del vecindario vienen en un archivo CSV. Los datos constructivos, de calidad y de la venta están en una base PostgreSQL en Neon. Los de garaje, sótano, piscina y elementos misceláneos están en cuatro colecciones de MongoDB Atlas. Cada fuente tiene sus propias convenciones: calidades guardadas como identificadores numéricos, un registro por piso en lugar de uno por propiedad, enteros en formato Extended JSON y documentos que solo existen para las propiedades que tienen el elemento. Por eso no basta con copiar las tablas. Hay que decidir qué fuente define el universo de propiedades, cómo unir sin perder ni multiplicar filas y cómo representar lo que falta.

**Objetivo.** Construir en **Azure Data Factory (ADF)** un proceso ETL que parta de los 2.930 `PID` de `AmesProperty.csv` y les integre por `PID` las tablas de Neon (`amesDB`) y las colecciones de MongoDB (`garage`, `bsmt`, `pool`, `misc`). El proceso aplica las transformaciones obligatorias (área habitable, suma de habitaciones y baños por piso, mes y año de venta, sustitución del año de remodelación y traducción de calidades) y la regla de faltantes (`NA` en cualitativos y `0` en numéricos). El resultado es `out/salida.csv`, con **una fila por propiedad y los 81 campos en el orden requerido, en `snake_case`**.

El objetivo se considera cumplido si la salida (a) tiene 2.930 filas y 81 columnas, (b) contiene exactamente los `PID` del CSV base, sin duplicados, y (c) coincide por `PID` con las fuentes en cada uno de los 81 campos. La sección 7 presenta esas comprobaciones.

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

Las colecciones se leen de la base `test` del clúster de MongoDB Atlas configurado en `ls_mongo_atlas` (§6.1). Los archivos de [`sources/mongoCollections/`](sources/mongoCollections/) (`test.garage.json`, `test.bsmt.json`, `test.pool.json` y `test.misc.json`) son la exportación de esas colecciones en MongoDB Extended JSON [9]. La copia de ADF leyó de Atlas el mismo número de documentos que contiene cada archivo (Figura 19), así que el perfilado se hizo sobre los JSON, sin credenciales.

#### Inventario de las colecciones

| Colección | Documentos | `PID` únicos | Documentos sin `PID` | `PID` duplicados | `PID` que no están en el CSV | Propiedades con documento | Documentos con algún campo ausente | Campos que aporta a `salida.csv` |
|---|---:|---:|---:|---:|---:|---|---:|---|
| `garage` | 2.773 | 2.773 | 0 | 0 | 0 | 2.773 de 2.930 (157 sin documento) | 2 | `garage_type`, `garage_yr_blt`, `garage_finish`, `garage_cars`, `garage_area`, `garage_qual`, `garage_cond` |
| `bsmt` | 2.851 | 2.851 | 0 | 0 | 0 | 2.851 de 2.930 (79 sin documento) | 5 | `bsmt_qual`, `bsmt_cond`, `bsmt_exposure`, `bsmt_fin_type_1`, `bsmt_fin_sf_1`, `bsmt_fin_type_2`, `bsmt_fin_sf_2`, `bsmt_unf_sf`, `total_bsmt_sf`, `bsmt_full_bath`, `bsmt_half_bath` |
| `pool` | 13 | 13 | 0 | 0 | 0 | 13 de 2.930 (2.917 sin documento) | 0 | `pool_area`, `pool_QC` |
| `misc` | 106 | 106 | 0 | 0 | 0 | 106 de 2.930 (2.824 sin documento) | 0 | `misc_feature`, `misc_val` |

**Tipos observados.** En las cuatro colecciones, `PID` y todos los campos numéricos son enteros de 64 bits, que la exportación representa como `{"$numberLong": "…"}`. Los campos cualitativos son cadenas. Ningún documento tiene valores `null` explícitos ni cadenas vacías: cuando un dato no existe, el campo no aparece en el documento. Además de `_id`, `garage` trae `Order` (el número de fila del conjunto original); ninguno de los dos va a la salida, y el mapeo explícito de la copia los excluye (§6.2).

#### Documentos con campos ausentes

| Colección | `PID` | Campos ausentes | Campos presentes |
|---|---|---|---|
| `garage` | `903426160` | `Garage Yr Blt`, `Garage Finish` | `Garage Type = Detchd`, `Garage Cars = 1`, `Garage Area = 360`, `Garage Qual = NA`, `Garage Cond = NA` |
| `garage` | `910201180` | Todos excepto `Garage Type` | `Garage Type = Detchd` |
| `bsmt` | `903230120` | Los 11 campos de sótano | Solo `PID` |
| `bsmt` | `528445060`, `528458090`, `907194130` | `Bsmt Exposure` | Los otros 10 campos |
| `bsmt` | `528142130` | `BsmtFin Type 2` | Los otros 10 campos (entre ellos `BsmtFin SF 2 = 479`) |

En total faltan 8 campos en `garage` y 15 en `bsmt`. `pool` y `misc` no tienen documentos incompletos.

#### Situaciones que no deben confundirse

| Situación | Dónde ocurre | Ejemplo | Tratamiento |
|---|---|---|---|
| Documento ausente | 157 propiedades en `garage`, 79 en `bsmt`, 2.917 en `pool` y 2.824 en `misc` | `PID 527302110` no tiene documento en `pool` | Tras la unión *left outer*, los campos de la colección quedan nulos y pasan a `NA` o `0` (§5.6) |
| Campo ausente en un documento presente | 8 campos en `garage` y 15 en `bsmt` (tabla anterior) | `PID 903426160` tiene garaje, pero no `Garage Yr Blt` | La copia deja la celda vacía, el Data Flow la lee como nula y pasa a `NA` o `0` |
| `NA` escrito en la fuente | `Garage Qual` y `Garage Cond` del `PID 903426160` | `"Garage Qual": "NA"` | Es un valor de la fuente y se conserva |
| Cero válido | `BsmtFin SF 1` (851), `BsmtFin SF 2` (2.499), `Bsmt Unf SF` (165), `Bsmt Full Bath` (1.629), `Bsmt Half Bath` (2.675) y `Misc Val` (3) | `PID 535450070`: `Misc Feature = Othr`, `Misc Val = 0` | Se conserva; no es una ausencia |
| Valor `null` explícito | No ocurre | — | — |

**Evidencia.** El perfilado es reproducible con:

```python
import json
from collections import Counter
for c in ["garage", "pool", "bsmt", "misc"]:
    docs = json.load(open(f"sources/mongoCollections/test.{c}.json", encoding="utf-8"))
    pids = Counter(d["PID"]["$numberLong"] for d in docs if "PID" in d)
    campos = Counter(k for d in docs for k in d)
    faltan = {k: len(docs) - n for k, n in campos.items() if n < len(docs)}
    print(c, len(docs), len(pids), sum(n > 1 for n in pids.values()), faltan)
# garage 2773 2773 0 {'Garage Yr Blt': 2, 'Garage Finish': 2, 'Garage Cars': 1, 'Garage Area': 1, 'Garage Qual': 1, 'Garage Cond': 1}
# pool 13 13 0 {}
# bsmt 2851 2851 0 {'Bsmt Qual': 1, 'Bsmt Cond': 1, 'Bsmt Exposure': 4, 'BsmtFin Type 1': 1, 'BsmtFin SF 1': 1, 'BsmtFin Type 2': 2, 'BsmtFin SF 2': 1, 'Bsmt Unf SF': 1, 'Total Bsmt SF': 1, 'Bsmt Full Bath': 1, 'Bsmt Half Bath': 1}
# misc 106 106 0 {}
```

La cobertura frente al CSV se reproduce con `notebooks/verificacion_complementaria.py` (§7.3). El notebook de validación repite el control de `PID` duplicados o ausentes en cada colección antes de comparar; las pruebas `Cardinalidad de garage`, `pool`, `bsmt` y `misc` resultaron aprobadas.

**Consecuencias para el diseño.**

1. Ninguna colección cubre todas las propiedades, así que las cuatro se unen con *left outer* desde el CSV. Un *inner join* con `pool` dejaría solo 13 filas.
2. Los `PID` son únicos en cada colección: ninguna unión puede multiplicar propiedades y no hace falta agregar antes de unir.
3. Los enteros llegan como objetos `$numberLong`, por lo que la copia los extrae con rutas JSON explícitas (§6.2).
4. Un documento ausente y un campo ausente deben terminar igual en la salida (`NA` o `0`), mientras que un cero de la fuente debe conservarse. La regla se aplica después de las uniones (§5.6).

### 3.4 Síntesis de la exploración

| Fuente y objeto | Llave | Cardinalidad respecto a `PID` | Tamaño observado | Problema de calidad | Aporte a la salida |
|---|---|---|---:|---|---|
| CSV `AmesProperty.csv` | `PID` | 1:1 (define el universo) | 2.930 filas × 19 columnas | `Lot Frontage` vacío en 490 filas y `Year Remod/Add` en 1.569; nombres completos en `Neighborhood`, `Condition 1/2` y `Lot Shape` | 19 campos |
| Neon `amesdbtemp` | `pid` (PK) | 1:1 | 2.930 filas | Calidades y zonificación como identificadores; `Central Air` booleano; `NULL` en `Mas Vnr Type` (23), `Mas Vnr Area` (23) y `electrical` (1) | 31 campos y `gr_liv_area` (calculado) |
| Neon `saleproperty` | `pid` (PK) | 1:1 | 2.930 filas | Espacio final en `'WD '` (2.536 filas); `Sale Date` como `timestamp` | 5 campos |
| Neon `floordetail` | `(pid, Floor)` | 1:N (1.252 propiedades con 2 pisos) | 4.182 filas, 2.930 `pid` | Varias filas por propiedad | 3 campos sumados por `pid` |
| Neon `typequality` | `id` | N:1 (catálogo) | 5 filas | 0 códigos sin correspondencia | Código de las 4 calidades |
| Neon `mszoning` | `id` | N:1 (catálogo) | 8 filas | 0 códigos sin correspondencia | Código de `MS_zoning` |
| Neon `mssubclass` | `code` | N:1 (catálogo) | 16 filas | 0 códigos sin correspondencia | Ninguno (`MS_sub_class` conserva el código numérico) |
| MongoDB `garage` | `PID` | 0..1 | 2.773 documentos | 157 propiedades sin documento; 2 documentos incompletos | 7 campos |
| MongoDB `bsmt` | `PID` | 0..1 | 2.851 documentos | 79 propiedades sin documento; 5 documentos incompletos | 11 campos |
| MongoDB `pool` | `PID` | 0..1 | 13 documentos | 2.917 propiedades sin documento | 2 campos |
| MongoDB `misc` | `PID` | 0..1 | 106 documentos | 2.824 propiedades sin documento | 2 campos |

Los aportes suman los 81 campos: 19 del CSV, 32 de `amesdbtemp` (incluido `gr_liv_area`), 5 de `saleproperty`, 3 de `floordetail` y 22 de MongoDB.

**Hallazgos que modificaron el diseño del ETL.**

1. El CSV es la única fuente con los 2.930 `PID` sin vacíos ni duplicados, así que define el universo y todas las uniones son *left outer* desde él (§4).
2. `floordetail` es 1:N: se agrega por `pid` en `aggFloor` antes de unirla. Sin esa agregación la salida tendría 4.182 filas (§5.2, §7.3).
3. Las colecciones de MongoDB tienen cobertura parcial: la unión *left outer* conserva las propiedades sin documento y `drvNulosMongo`, al final del flujo, reemplaza los nulos (§5.6).
4. Las calidades y la zonificación son identificadores: se traducen con cachés de catálogo. `Central Air` pasa de booleano a `Y`/`N` y los textos de venta pasan por `trim()` (§5.3, §5.5).
5. Los faltantes del CSV y de Neon tienen reglas propias: `Year Remod/Add` toma `Year Built`, `Lot Frontage` y `Mas Vnr Area` pasan a `0`, y `Mas Vnr Type` y `electrical` pasan a `NA` (§5.4, §6.3).
6. El Data Flow no lee MongoDB Atlas y los enteros llegan en Extended JSON: las colecciones se copian primero a `raw/mongo/` con un mapeo explícito (§6.2).

---

## 4. Diseño de la integración

**Universo de propiedades.** La lista base de `PID` la define `AmesProperty.csv`: 2.930 propiedades, sin vacíos ni duplicados (§3.1). El Data Flow parte de esa lista y todas las uniones son *left outer* sobre `PID`, de modo que ninguna fuente puede quitar propiedades ni agregar propiedades que no estén en el CSV.

**Flujo de integración.**

```mermaid
flowchart LR
    CSV["AmesProperty.csv<br/>2.930 PID"] --> J1(["jDb"])
    DB["amesdbtemp<br/>2.930 filas"] --> J1
    J1 --> J2(["jSale"])
    SALE["saleproperty<br/>2.930 filas"] --> J2
    J2 --> J3(["jFloor"])
    FLOOR["floordetail<br/>4.182 filas"] --> AGG["aggFloor<br/>sum por pid: 2.930"] --> J3
    J3 --> J4(["jGarage"])
    GAR["garage<br/>2.773 docs"] --> J4
    J4 --> J5(["jBsmt"])
    BSMT["bsmt<br/>2.851 docs"] --> J5
    J5 --> J6(["jPool"])
    POOL["pool<br/>13 docs"] --> J6
    J6 --> J7(["jMisc"])
    MISC["misc<br/>106 docs"] --> J7
    J7 --> NUL["drvNulosMongo<br/>NA / 0"] --> OUT["salida.csv<br/>2.930 × 81"]
```

| Paso | Entrada izquierda | Entrada derecha | Preparación previa | Tipo de unión | Llave | Filas antes → después | Justificación |
|---|---|---|---|---|---|---|---|
| `jDb` | CSV (2.930) | `amesdbtemp` (2.930 filas, 2.930 `pid`) | Códigos de calidad y zonificación por caché, `Central Air` a `Y`/`N`, `Gr Liv Area` | Left outer | `PID = pid_db` | 2.930 → 2.930 | Relación `1:1`; los 2.930 `PID` del CSV tienen registro |
| `jSale` | `jDb` | `saleproperty` (2.930 filas, 2.930 `pid`) | `month()` y `year()` de `Sale Date`; `trim()` en textos | Left outer | `PID = pid_sale` | 2.930 → 2.930 | Relación `1:1` |
| `jFloor` | `jSale` | `aggFloor` (4.182 filas agregadas a 2.930) | `sum()` por `pid` antes de unir | Left outer | `PID = pid_floor` | 2.930 → 2.930 | La relación `1:N` se resuelve con la agregación; sin ella se duplicarían 1.252 propiedades |
| `jGarage` | `jFloor` | `garage` (2.773 documentos, 2.773 `PID` únicos) | Copia a `raw/mongo/garage.csv` | Left outer | `PID = pid_garage` | 2.930 → 2.930 | 157 propiedades sin garaje se conservan |
| `jBsmt` | `jGarage` | `bsmt` (2.851 documentos, 2.851 `PID` únicos) | Copia a `raw/mongo/bsmt.csv` | Left outer | `PID = pid_bsmt` | 2.930 → 2.930 | 79 propiedades sin sótano se conservan |
| `jPool` | `jBsmt` | `pool` (13 documentos, 13 `PID` únicos) | Copia a `raw/mongo/pool.csv` | Left outer | `PID = pid_pool` | 2.930 → 2.930 | 2.917 propiedades sin piscina se conservan |
| `jMisc` | `jPool` | `misc` (106 documentos, 106 `PID` únicos) | Copia a `raw/mongo/misc.csv` | Left outer | `PID = pid_misc` | 2.930 → 2.930 | 2.824 propiedades sin elementos misceláneos se conservan |

Las filas de cada paso se tomaron del diagnóstico de cada transformación en el monitoreo de ADF ("Rows calculated") en la ejecución del 28/11/2026; en las cuatro colecciones no hay documentos con `PID` que no esté en el CSV. Antes de cada unión, un `select` renombra la llave de la fuente derecha (`pid_db`, `pid_sale`, `pid_floor`, `pid_garage`, …) para que la salida no tenga dos columnas `PID`.

**Propiedades sin registro en MongoDB.** La unión *left outer* las conserva con nulos en los campos de la colección; después de la última unión, `drvNulosMongo` reemplaza esos nulos por `NA` en los campos cualitativos y por `0` en los numéricos (§5.6). `iifNull` solo actúa sobre nulos, así que un `0` que ya venía en la fuente se conserva.

**Ninguna unión multiplica propiedades.** Cada fuente derecha tiene como máximo un registro por `PID`: `amesdbtemp` y `saleproperty` por su llave primaria, `aggFloor` por la agregación y las colecciones de MongoDB porque sus `PID` son únicos (2.773/2.773, 2.851/2.851, 13/13 y 106/106). En la ejecución, cada una de las siete uniones calculó 2.930 filas, `sinkSalida` escribió 2.930 (Figura 23) y el notebook de validación encontró 0 `PID` duplicados.

**Ninguna unión elimina propiedades.** Todas las uniones son *left outer* desde el CSV, y el notebook confirma 0 `PID` faltantes y 0 adicionales frente al CSV base.

![Figura 8. Data Flow df_ames_integracion con fuentes, cachés, agregación y uniones](ss_adf/02_dataflow_general.png)

*Figura 8. Data Flow `df_ames_integracion`: la fila superior es el flujo principal desde el CSV hasta `sinkSalida`; las filas inferiores son las demás fuentes y sus preparaciones (28/11/2026).*

![Figura 9. Configuración de las uniones jDb y jFloor](ss_adf/08_joins_left_outer.png)

*Figura 9. Uniones `jDb` (CSV con `amesdbtemp`) y `jFloor` (con `aggFloor`): tipo Left outer y condición sobre `PID`. Las otras cinco uniones usan la misma configuración (28/11/2026).*

---

## 5. Transformaciones

### 5.1 Área habitable

`Gr Liv Area` se calcula en la transformación `drvAmesDb` a partir de las tres áreas de piso de `amesdbtemp` (`"1st Flr SF"`, `"2nd Flr SF"` y `"Low Qual Fin SF"`, las tres de tipo `bigint`):

```text
gr_liv_area = iifNull({1st Flr SF}, 0) + iifNull({2nd Flr SF}, 0) + iifNull({Low Qual Fin SF}, 0)
```

Por ser columnas `bigint` no pueden contener valores no numéricos, y la exploración encontró 0 nulos en las tres (Figura 5); `iifNull(…, 0)` queda como protección para que un nulo futuro no anule la suma completa.

![Figura 10. Expresión de gr_liv_area en drvAmesDb](ss_adf/04_gr_liv_area.png)

*Figura 10. Expresión de `gr_liv_area` en el generador de expresiones de `drvAmesDb` (28/11/2026).*

**Comprobación por fila.** Se recalculó la suma para cada `PID` con los valores de `amesdbtemp` y se comparó con `out/salida.csv`: **0 discrepancias** en 2.930 filas. El notebook de validación también verifica en cada fila de la salida que `1st_flr_sf + 2nd_flr_sf + low_qual_fin_sf = gr_liv_area` y reporta 0 filas con diferencia. Los tres términos importan: 1.252 propiedades tienen segundo piso y 40 tienen área de baja calidad.

| `PID` | `1st Flr SF` | `2nd Flr SF` | `Low Qual Fin SF` | `gr_liv_area` en la salida |
|---|---:|---:|---:|---:|
| `526351010` | 1.329 | 0 | 0 | 1.329 |
| `527105010` | 928 | 701 | 0 | 1.629 |
| `903484080` | 866 | 504 | 114 | 1.484 |

### 5.2 Habitaciones y baños

Se agrega `public.floordetail` por `pid` sumando `bedrooms`, `"Full Bath"` y `"Half Bath"` antes de unirlo con la tabla base, reduciendo de **4.182** filas a **2.930** filas únicas por propiedad (verificado en las Figuras 1, 2, 3 y 4).

En ADF la agregación es la transformación `aggFloor`, que se ejecuta inmediatamente después de leer `floordetail` y antes de la unión `jFloor`. Agrupa por `pid` (renombrado `pid_floor`) y suma los tres campos, reemplazando posibles nulos por 0 antes de sumar:

```text
bedroom   = sum(iifNull(bedrooms, toLong(0)))
full_bath = sum(iifNull({Full Bath}, toLong(0)))
half_bath = sum(iifNull({Half Bath}, toLong(0)))
```

![Figura 11. Configuración de aggFloor: agrupación por pid y sumas](ss_adf/07_floordetail_aggregate.png)

*Figura 11. `aggFloor`: agrupación por `pid` (arriba) y expresiones de agregación (abajo) (28/11/2026).*

En la ejecución del pipeline, `aggFloor` produjo **2.930 filas**, una por propiedad, a partir de las 4.182 de `floordetail` (Figura 12).

![Figura 12. Diagnóstico de aggFloor en el monitoreo: 2.930 filas](ss_adf/14_aggfloor_filas_monitoreo.png)

*Figura 12. Diagnóstico de `aggFloor` en la ejecución del 28/11/2026: 2.930 filas calculadas.*

**Comparación con la fuente.** Se sumaron los registros de `floordetail` por `PID` y se compararon con `out/salida.csv`: **0 discrepancias** en `bedroom`, `full_bath` y `half_bath` para los 2.930 `PID`. Los tres `PID` de muestra de las Figuras 3 y 4 quedan en la salida con los mismos valores agregados: `526351010` → `(3, 1, 1)`, `527105010` → `(3, 2, 1)` y `527163010` → `(3, 2, 1)`. El notebook reporta `Agregación de FloorDetail por PID` sin diferencias.

### 5.3 Fecha de venta

`Sale Date` es de tipo `timestamp without time zone` en `saleproperty`, sin nulos y con ventas entre 2006 y 2010. La transformación `drvSale` extrae el mes y el año con funciones de fecha y, en la misma transformación, limpia los espacios de `Sale Type` y `Sale Condition` (el valor `'WD '` de la Figura 6 queda como `WD`):

```text
mo_sold        = month({Sale Date})
yr_sold        = year({Sale Date})
sale_type      = trim({Sale Type})
sale_condition = trim({Sale Condition})
```

![Figura 13. Expresiones de drvSale](ss_adf/06_mo_yr_sold_drvSale.png)

*Figura 13. Expresiones de `drvSale` para mes y año de venta y limpieza de espacios (28/11/2026).*

**Comprobación contra la fuente.** Se extrajeron mes y año de `"Sale Date"` para cada registro de `saleproperty` y se compararon con `out/salida.csv`: **0 discrepancias** en 2.930 `PID`. El notebook reporta `Mes y año derivados de Sale Date` con 0 diferencias.

| `PID` | `Sale Date` en Neon | `mo_sold` | `yr_sold` |
|---|---|---:|---:|
| `526301100` | 2010-05-23 00:00:00 | 5 | 2010 |
| `527105010` | 2010-03-16 00:00:00 | 3 | 2010 |
| `907194160` | 2009-04-25 00:00:00 | 4 | 2009 |

### 5.4 Fecha de remodelación

`Year Remod/Add` solo existe en `AmesProperty.csv`; no está en `amesdbtemp` ni en las demás tablas de Neon. La columna está presente, pero **1.569 de las 2.930 propiedades (53,55 %)** no registran año de remodelación; las 1.361 restantes traen un valor entre 1950 y 2010. La regla aplicada en el Data Flow sustituye el valor ausente por `Year Built`:

```text
year_remod_add = iifNull({Year Remod/Add}, {Year Built})
```

(`pipelines/dataflow/df_ames_integracion.json`, línea 308; Figura 14.)

![Figura 14. Expresiones de drvAmesCsv: Year Remod/Add, Lot Frontage y códigos opcionales](ss_adf/03_year_remod_drvAmesCsv.png)

*Figura 14. `drvAmesCsv`: sustitución de `Year Remod/Add` por `Year Built`, `Lot Frontage` vacío a 0 y conversiones opcionales a códigos (28/11/2026).*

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

(`pipelines/dataflow/df_ames_integracion.json`, líneas 336–341; Figura 15.)

![Figura 15. Lookups de calidad y zonificación en drvAmesDb](ss_adf/05_calidad_drvAmesDb.png)

*Figura 15. `drvAmesDb`: traducción de calidades con `cacheTypeQuality`, de zonificación con `cacheMsZoning` y conversión de `Central Air` (28/11/2026).*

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

La regla se aplica en una sola transformación, `drvNulosMongo`, ubicada **después de la última unión** (`jMisc`) y antes de `selSalida` (Figura 20). Tiene que estar ahí: cuando una propiedad no tiene documento, los nulos aparecen al hacer la unión *left outer*, y antes de unir no hay ninguna fila que corregir.

```text
<campo cualitativo> = iifNull(<campo>, 'NA')   -- 11 campos
<campo numérico>    = iifNull(<campo>, 0)      -- 11 campos
```

(`pipelines/dataflow/df_ames_integracion.json`, líneas 478–499.)

| Tipo | Campos | Valor si falta |
|---|---|---|
| Cualitativos (11) | `garage_type`, `garage_finish`, `garage_qual`, `garage_cond`, `bsmt_qual`, `bsmt_cond`, `bsmt_exposure`, `bsmt_fin_type_1`, `bsmt_fin_type_2`, `pool_QC`, `misc_feature` | `NA` |
| Numéricos (11) | `garage_yr_blt`, `garage_cars`, `garage_area`, `bsmt_fin_sf_1`, `bsmt_fin_sf_2`, `bsmt_unf_sf`, `total_bsmt_sf`, `bsmt_full_bath`, `bsmt_half_bath`, `pool_area`, `misc_val` | `0` |

**Documento ausente y campo ausente siguen el mismo camino.** Si la propiedad no tiene documento, la unión deja nulos todos los campos de la colección. Si el documento existe pero le falta un campo, la ruta del mapeo de la copia (por ejemplo `$['Garage Yr Blt']['$numberLong']`) no encuentra nada y escribe una celda vacía en `raw/mongo/garage.csv`; el Data Flow la lee como nula. En ambos casos actúa el mismo `iifNull`.

**Un cero de la fuente se conserva.** `iifNull` solo reemplaza nulos, así que un `0` leído de MongoDB llega intacto. En la salida, el cero de un documento presente se distingue del cero de un documento ausente por su campo cualitativo acompañante: en `misc`, `misc_feature` vale `Shed` u `Othr` cuando el documento existe y `NA` cuando no.

| Caso | `PID` | En MongoDB | En `salida.csv` |
|---|---|---|---|
| Documento ausente | `527302110` | Sin documento en `pool` | `pool_area = 0`, `pool_QC = NA` |
| Documento sin ningún campo de datos | `903230120` | `bsmt` solo con `PID` | Los 5 cualitativos en `NA` y los 6 numéricos en `0` |
| Campo ausente en documento presente | `903426160` | `garage` sin `Garage Yr Blt` ni `Garage Finish` | `garage_yr_blt = 0`, `garage_finish = NA`; se conservan `garage_type = Detchd`, `garage_cars = 1`, `garage_area = 360` |
| Campo ausente en documento presente | `528142130` | `bsmt` sin `BsmtFin Type 2` | `bsmt_fin_type_2 = NA`; se conserva `bsmt_fin_sf_2 = 479` |
| `NA` escrito en la fuente | `903426160` | `Garage Qual = "NA"`, `Garage Cond = "NA"` | `garage_qual = NA`, `garage_cond = NA` (valor original) |
| Cero válido | `535450070` | `Misc Feature = Othr`, `Misc Val = 0` | `misc_feature = Othr`, `misc_val = 0` |
| Cero válido | `528445060` | `BsmtFin SF 1 = 0` | `bsmt_fin_sf_1 = 0` |

**Conciliación de los marcadores.** Cada `NA` o `0` de la salida se explica por una de tres causas: documento ausente, campo ausente o valor original de la fuente. Los conteos cuadran en las 22 columnas:

| Columnas de `salida.csv` | Marcador | Total en la salida | Documento ausente | Campo ausente | Valor original |
|---|---|---:|---:|---:|---:|
| `garage_type` | `NA` | 157 | 157 | 0 | 0 |
| `garage_finish` | `NA` | 159 | 157 | 2 | 0 |
| `garage_qual`, `garage_cond` | `NA` | 159 cada una | 157 | 1 | 1 (`NA` textual) |
| `garage_yr_blt` | `0` | 159 | 157 | 2 | 0 |
| `garage_cars`, `garage_area` | `0` | 158 cada una | 157 | 1 | 0 |
| `bsmt_qual`, `bsmt_cond`, `bsmt_fin_type_1` | `NA` | 80 cada una | 79 | 1 | 0 |
| `bsmt_exposure` | `NA` | 83 | 79 | 4 | 0 |
| `bsmt_fin_type_2` | `NA` | 81 | 79 | 2 | 0 |
| `total_bsmt_sf` | `0` | 80 | 79 | 1 | 0 |
| `bsmt_fin_sf_1` | `0` | 931 | 79 | 1 | 851 |
| `bsmt_fin_sf_2` | `0` | 2.579 | 79 | 1 | 2.499 |
| `bsmt_unf_sf` | `0` | 245 | 79 | 1 | 165 |
| `bsmt_full_bath` | `0` | 1.709 | 79 | 1 | 1.629 |
| `bsmt_half_bath` | `0` | 2.755 | 79 | 1 | 2.675 |
| `pool_QC` / `pool_area` | `NA` / `0` | 2.917 | 2.917 | 0 | 0 |
| `misc_feature` | `NA` | 2.824 | 2.824 | 0 | 0 |
| `misc_val` | `0` | 2.827 | 2.824 | 0 | 3 |

**Comprobación por `PID`.** Se comparó cada celda de los 22 campos con su documento: valor original si el campo existe, `NA` o `0` si falta el documento o el campo. Resultado: **0 discrepancias** en 64.460 celdas (20.510 de `garage`, 32.230 de `bsmt`, 5.860 de `pool` y 5.860 de `misc`). El notebook reporta las pruebas `Valores de garage por PID`, `Valores de bsmt por PID`, `Valores de pool por PID` y `Valores de misc por PID` como **APROBADAS**.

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

### Matriz de transformaciones

El diccionario completo de los 81 campos, con su origen, está en [`out/out.md`](out/out.md). Esta matriz resume los campos que no son una copia directa.

| Campo de salida | Fuente y campo original | Regla | Implementación en ADF | Faltantes | Evidencia de validación |
|---|---|---|---|---|---|
| `gr_liv_area` | `amesdbtemp`: `1st Flr SF`, `2nd Flr SF`, `Low Qual Fin SF` | Suma de las tres áreas | `drvAmesDb` | `iifNull(…, 0)` en cada término (0 nulos en la fuente) | §5.1; notebook `Gr Liv Area por fila` |
| `bedroom`, `full_bath`, `half_bath` | `floordetail`: `bedrooms`, `Full Bath`, `Half Bath` | Suma por `pid` antes de unir | `aggFloor` | `iifNull(…, 0)` antes de sumar | §5.2; `Agregación de FloorDetail por PID` |
| `mo_sold`, `yr_sold` | `saleproperty`: `Sale Date` | `month()` y `year()` | `drvSale` | Sin nulos en la fuente | §5.3; `Mes y año derivados de Sale Date` |
| `year_remod_add` | CSV: `Year Remod/Add`, `Year Built` | Vacío → `Year Built` | `drvAmesCsv` | 1.569 sustituciones | §5.4; `Year Remod Add contra la fuente` |
| `exter_qual`, `exter_cond`, `heating_QC`, `kitchen_qual` | `amesdbtemp` (id) → `typequality.code` | Búsqueda en catálogo | `cacheTypeQuality` en `drvAmesDb` | 0 códigos sin correspondencia | §5.5; `Códigos de calidad derivados de TypeQuality` |
| `MS_zoning` | `amesdbtemp.MS Zoning` (id) → `mszoning.code` | Búsqueda en catálogo | `cacheMsZoning` en `drvAmesDb` | 0 códigos sin correspondencia | §5.5; `verificacion_complementaria.py` |
| `central_air` | `amesdbtemp.Central Air` (`boolean`) | `true`/`false` → `Y`/`N` | `drvAmesDb` | Sin nulos en la fuente | §5.5; `verificacion_complementaria.py` |
| `sale_type`, `sale_condition` | `saleproperty` | `trim()` | `drvSale` | Sin nulos en la fuente | §5.3; `Espacios alrededor de valores`; `verificacion_complementaria.py` |
| `lot_frontage` | CSV: `Lot Frontage` | Vacío → `0` | `drvAmesCsv` | 490 ceros | `verificacion_complementaria.py` |
| `mas_vnr_type`, `electrical`, `mas_vnr_area` | `amesdbtemp` | `NULL` → `NA` (texto) o `0` (numérico) | `drvAmesDb` | 23, 1 y 23 sustituciones | `verificacion_complementaria.py` |
| `neighborhood`, `condition_1`, `condition_2`, `lot_shape` | CSV | Nombre completo → código | `case()` en `drvAmesCsv` | — | §5.7; `Opcional: …` |
| 22 campos de MongoDB | `garage`, `bsmt`, `pool`, `misc` | Documento o campo ausente → `NA` o `0` | `drvNulosMongo` | 6.779 `NA` y los ceros de §5.6 | §5.6; `Valores de … por PID` |
| 35 campos de copia directa | CSV, `amesdbtemp`, `saleproperty` | Solo cambio de nombre a `snake_case` | `select` | Los `NA` textuales de la fuente se conservan | `verificacion_complementaria.py`: 0 diferencias |

---

## 6. Implementación en Azure Data Factory

La implementación usa la factoría `adf-ames-icesi` y la cuenta de almacenamiento `ames1` (contenedores `raw` y `out`), ambas en la región North Central US. La factoría está conectada a este repositorio (rama `main`, carpeta `pipelines/`), así que los JSON de linked services, datasets, pipelines y Data Flow que se describen aquí están versionados en [`pipelines/`](pipelines/).

### 6.1 Linked services y datasets

| Linked service | Tipo | Uso |
|---|---|---|
| `ls_http_github` | HTTP | Lee `sources/AmesProperty.csv` desde este repositorio |
| `ls_blob_ames1` | Azure Blob Storage | Zona de aterrizaje `raw` y salida `out` |
| `ls_neon_amesdb` | Azure Database for PostgreSQL (v1.0) | Base `amesDB` en Neon, con SSL y endpoint directo (sin *pooler*) |
| `ls_mongo_atlas` | MongoDB Atlas | Base `test` con las colecciones `garage`, `pool`, `bsmt` y `misc` |

Las contraseñas quedan cifradas dentro de ADF (`encryptedCredential`): los JSON del repositorio conservan el servidor y el usuario (o el nombre de la cuenta de almacenamiento), pero ninguna contraseña (Figura 17).

| Dataset | Tipo | Ubicación | Parámetros |
|---|---|---|---|
| `ds_http_ames_csv` | Binary sobre HTTP | `sources/AmesProperty.csv` | — |
| `ds_blob_raw_ames_csv` | Binary sobre Blob | `raw/ames/AmesProperty.csv` | — |
| `ds_neon_tabla` | Tabla de PostgreSQL | `public.<tabla>` | `tabla` |
| `ds_mongo_coleccion` | Colección de MongoDB Atlas | `<coleccion>` | `coleccion` |
| `ds_blob_csv` | Texto delimitado sobre Blob | `<contenedor>/<carpeta>/<archivo>` | `contenedor`, `carpeta`, `archivo`, `delimitador` |

Los datasets parametrizados evitan crear uno por tabla o por archivo: `ds_neon_tabla` se reutiliza para las cinco tablas de Neon y `ds_blob_csv` para el CSV base, las cuatro copias de MongoDB y la salida. `ds_blob_json` quedó de una primera versión que exportaba MongoDB a JSON y ningún pipeline lo usa.

### 6.2 Pipelines y dependencias

| Pipeline | Actividades | Qué hace |
|---|---|---|
| `pl_ingesta_csv_raw` | Copy `copy_csv_github_a_raw` | Copia binaria de `AmesProperty.csv` desde GitHub a `raw/ames/` |
| `pl_copia_mongo_raw` | ForEach `ForEach_coleccion` con Copy `copy_mongo_a_raw` | Copia cada colección de MongoDB a `raw/mongo/<coleccion>.csv` con un mapeo explícito de campos por colección (parámetro `colecciones`) |
| `pl_ames_etl` | 2 Execute Pipeline y 1 Execute Data Flow | Pipeline maestro: ejecuta las dos ingestas en paralelo y solo cuando ambas terminan en *Succeeded* lanza `df_ames_integracion` |

![Figura 16. Pipeline maestro pl_ames_etl](ss_adf/01_pipeline_maestro.png)

*Figura 16. Pipeline maestro `pl_ames_etl`: las dos ingestas en paralelo y el Data Flow con dependencia de éxito de ambas (28/11/2026).*

![Figura 17. Linked services de la factoría](ss_adf/11_linked_services.png)

*Figura 17. Los cuatro linked services, sin parámetros sensibles visibles (28/11/2026).*

**MongoDB pasa primero por `raw`.** Mapping Data Flows no puede leer MongoDB Atlas directamente, así que `pl_copia_mongo_raw` copia cada colección a un CSV en `raw/mongo/` y el Data Flow lee esos archivos. El conector devuelve los enteros largos en formato Extended JSON (`{"$numberLong": "…"}`), por lo que el mapeo de la copia lee `$['PID']['$numberLong']` y lo mismo en los campos numéricos. Cada copia leyó y escribió el mismo número de documentos que tiene su colección (Figuras 18 y 19).

![Figura 18. Ejecución de pl_copia_mongo_raw](ss_adf/15_monitoreo_copia_mongo.png)

*Figura 18. Ejecución de `pl_copia_mongo_raw`: el ForEach y sus cuatro copias terminaron en Succeeded (28/11/2026).*

![Figura 19. Filas leídas y escritas por colección de MongoDB](ss_adf/16_filas_copiadas_mongo.png)

*Figura 19. Filas leídas y escritas en cada copia: `garage` 2.773, `pool` 13, `bsmt` 2.851 y `misc` 106 (28/11/2026).*

### 6.3 Data Flow `df_ames_integracion`

El Data Flow (Figura 8) tiene diez fuentes: el CSV base en `raw/ames/` (separador `;`), cinco tablas de Neon (`amesdbtemp`, `saleproperty`, `floordetail`, `typequality` y `mszoning`) y los cuatro CSV de MongoDB en `raw/mongo/`. Sus transformaciones principales son:

| Transformación | Tipo | Función |
|---|---|---|
| `drvAmesCsv` | Derived column | `lot_frontage` vacío a 0, `year_remod_add` (§5.4) y códigos opcionales (§5.7) |
| `drvAmesDb` | Derived column | Códigos de calidad y zonificación (§5.5), `central_air`, `gr_liv_area` (§5.1) y faltantes de Neon: `Mas Vnr Type` y `electrical` a `'NA'`, `Mas Vnr Area` a 0 |
| `drvSale` | Derived column | Mes y año de venta, `trim()` de textos (§5.3) |
| `aggFloor` | Aggregate | Suma por `pid` de FloorDetail (§5.2) |
| `cacheTypeQuality`, `cacheMsZoning` | Sink en caché | Catálogos de 5 y 8 filas para los *lookups* |
| `jDb` … `jMisc` | Join | Siete uniones *left outer* sobre `PID` (§4) |
| `drvNulosMongo` | Derived column | Nulos de MongoDB a `NA` o 0 (Figura 20, §5.6) |
| `selSalida` | Select | Los 81 campos en el orden del enunciado y en `snake_case` |
| `sinkSalida` | Sink | Escribe `salida.csv` (Figura 21) |

![Figura 20. Tratamiento de nulos de MongoDB en drvNulosMongo](ss_adf/09_nulos_mongo_NA_0.png)

*Figura 20. `drvNulosMongo`: campos cualitativos a `'NA'` (izquierda) y numéricos a 0 (derecha) (28/11/2026).*

**Configuración del sink.** `sinkSalida` escribe con `ds_blob_csv` en `out/salida/salida.csv`, con la opción *Output to single file* y limpiando la carpeta antes de escribir. Para generar un único archivo, el sink usa una sola partición; ADF advierte que esto alarga la ejecución, pero con 2.930 filas el sink tardó 11 segundos. El archivo del repositorio, `out/salida.csv`, es la copia descargada de esa ubicación.

![Figura 21. Configuración de sinkSalida](ss_adf/10_sink_salida.png)

*Figura 21. Pestaña Settings de `sinkSalida`: archivo único `salida.csv` y limpieza de la carpeta (28/11/2026).*

### 6.4 Ejecución y monitoreo

La ejecución de referencia es la del 28/11/2026 a las 10:49 (hora de Bogotá), lanzada con *Trigger now* sobre la versión publicada (Pipeline run ID `4464789c-231e-401c-97c3-ead92123d28e`). Duró 4 min 11 s en total: 21 s la copia del CSV, 30 s la copia de MongoDB y 3 min 32 s el Data Flow, de los cuales 2 min 16 s fueron el arranque del clúster.

![Figura 22. Monitoreo de la ejecución de pl_ames_etl](ss_adf/12_monitoreo_pipeline.png)

*Figura 22. Ejecución de `pl_ames_etl`: las tres actividades terminaron en Succeeded (28/11/2026).*

![Figura 23. Filas escritas por los sinks del Data Flow](ss_adf/13_monitoreo_dataflow_sinks.png)

*Figura 23. Resultado del Data Flow: `sinkSalida` escribió 2.930 filas y los cachés cargaron 5 y 8 filas (28/11/2026).*

**Reproducción.** Para volver a generar la salida: en ADF, abrir `pl_ames_etl`, elegir *Add trigger → Trigger now*, esperar a que termine (unos 4 minutos), descargar `out/salida/salida.csv` de la cuenta `ames1`, reemplazar `out/salida.csv` en el repositorio y ejecutar el notebook de validación.

### 6.5 Bitácora de errores

Errores encontrados durante la construcción del pipeline, en el orden síntoma → causa → corrección → evidencia. Sobre la versión final de la salida, la validación no encontró errores (§7.4).

| # | Síntoma | Causa | Corrección | Evidencia de que funcionó |
|---|---|---|---|---|
| 1 | `RequestDisallowedByAzure` al crear recursos en East US | La política de la suscripción de estudiante no permite esa región | Crear el storage y la factoría en North Central US | `location: northcentralus` en `pipelines/factory/adf-ames-icesi.json`; región visible en la Figura 19 |
| 2 | Error `26000` de sentencia preparada al leer las tablas de Neon | El endpoint con *pooler* (PgBouncer) no conserva las sentencias preparadas que usa el conector [8] | Usar el endpoint directo de Neon (sin `-pooler`) en `ls_neon_amesdb` | Las cinco fuentes de Neon se leen en la ejecución de referencia; `aggFloor` calcula 2.930 filas (Figura 12) |
| 3 | MongoDB Atlas no aparece como origen del Data Flow | El conector de MongoDB Atlas solo está disponible para la actividad Copy [3] | Copiar cada colección a `raw/mongo/<coleccion>.csv` con `pl_copia_mongo_raw` | Cuatro copias en *Succeeded* con filas leídas = escritas (Figuras 18 y 19) |
| 4 | `JsonUnsupportedHierarchicalComplexValue` en `PID` | Los enteros de 64 bits llegan como objeto `{"$numberLong": "…"}` [9], no como valor escalar | Mapear `$['PID']['$numberLong']` y los demás campos numéricos de la misma forma | Mapeo en `pipelines/pipeline/pl_copia_mongo_raw.json`; 0 diferencias en los 22 campos de MongoDB (§5.6) |
| 5 | `QuoteAllText cannot set to false` en el sink de la copia | El sink de texto delimitado de la copia no admite desactivar `quoteAllText` en esta configuración | Activar `quoteAllText`; el Data Flow lee los valores entre comillas | `"quoteAllText": true` en `pl_copia_mongo_raw.json`; el Data Flow escribe 2.930 filas (Figura 23) |
| 6 | El ForEach falla cuando `pl_copia_mongo_raw` se invoca desde `pl_ames_etl` | La lista `colecciones` llega como texto y no como arreglo | Convertirla con `@json(string(pipeline().parameters.colecciones))` | Las cuatro iteraciones del ForEach terminan en *Succeeded* (Figura 18) |
| 7 | La validación del Data Flow no encuentra `neighborhood` al redefinir `Neighborhood` | Los nombres de columna del Data Flow no distinguen mayúsculas de minúsculas, así que ambos nombres chocan | Calcular el código en `neighborhood_cod` y renombrarlo en `selAmesCsv` | Prueba `Opcional: Neighborhood` aprobada (§5.7) |

---

## 7. Validación de salida.csv

### 7.1 Estrategia

La salida se validó en tres niveles, de lo general a lo particular:

1. **Monitoreo de ADF.** Confirma que el pipeline terminó y cuántas filas calculó cada transformación (Figuras 12, 22 y 23).
2. **Notebook de autovalidación** ([`notebooks/validar_salida_ames.ipynb`](notebooks/validar_salida_ames.ipynb)). Ejecuta 28 pruebas sobre `out/salida.csv` con `NAMING_STYLE = "snake_case"` y la comparación con fuentes activada (`RUN_SOURCE_CHECKS`). Cubre esquema, `PID`, marcadores de faltantes, transformaciones obligatorias y opcionales, calidades y los 22 campos de MongoDB, siempre por fila o por `PID`.
3. **Verificación complementaria** ([`notebooks/verificacion_complementaria.py`](notebooks/verificacion_complementaria.py)). Cubre lo que el notebook no revisa. Reproduce las siete uniones con las fuentes locales para contar filas antes y después de cada una, y compara por `PID` los 43 campos de copia directa o con regla simple.

El notebook cubre 38 campos (incluidos `PID` y `gr_liv_area`, este último contra sus tres sumandos) y el script los 43 restantes, entre ellos esos tres sumandos, así que los 81 campos quedan contrastados con las fuentes. Ninguna prueba usa totales ni promedios, de modo que un error en una fila no puede compensarse con otro.

**Entorno y ejecución.** Python 3.12 con pandas 3.1 y Jupyter (nbconvert 7.17) en un entorno virtual local. No se necesitan credenciales: todas las comparaciones usan los archivos de `sources/`. El 28/11/2026 el notebook se ejecutó completo con `jupyter nbconvert --to notebook --execute --inplace` y quedó guardado con sus salidas. El repositorio tiene una sola versión de `out/salida.csv` (commit `7f82d05`, ejecución `4464789c-…`). El resumen de [`ss_adf/README.md`](ss_adf/README.md) corresponde a una ejecución anterior del notebook sobre ese mismo archivo, con el mismo resultado: 28 pruebas aprobadas y 0 errores. Si el pipeline vuelve a generar la salida, el notebook y el script deben ejecutarse de nuevo antes de reemplazar el archivo.

### 7.2 Resultados

| Verificación | Método | Resultado observado | Estado | Evidencia |
|---|---|---|---|---|
| Dimensiones | Notebook: `Dimensiones 2930 × 81` | 2.930 filas × 81 columnas | Aprobado | Notebook |
| `PID` válido y único | `PID válido y único` | 0 inválidos, 0 duplicados | Aprobado | Notebook |
| Cobertura de `PID` | `Cobertura de PID frente al CSV base` | 0 faltantes, 0 adicionales | Aprobado | Notebook |
| Convención y orden de encabezados | `Encabezados exactos en snake_case y orden correcto`, `Encabezados sin duplicados`, `Encabezados sin espacios` | Los 81 encabezados coinciden en nombre y orden. `PID`, `MS_sub_class`, `MS_zoning`, `heating_QC` y `pool_QC` conservan las siglas en mayúsculas | Aprobado | Notebook |
| Marcadores de faltantes | `Marcadores de faltantes`, `Compatibilidad de tipos y marcadores` | 0 celdas vacías; 13.315 celdas `NA`, todas en campos cualitativos; ningún `NA` en campos numéricos | Aprobado | Notebook; §7.3 |
| Espacios sobrantes | `Espacios alrededor de valores` | 0 valores con espacios al inicio o al final (el `'WD '` de Neon quedó como `WD`) | Aprobado | Notebook |
| Área habitable | `Gr Liv Area por fila` | 0 filas con diferencia | Aprobado | Notebook; §5.1 |
| Año de remodelación | `Year Remod Add sin marcador 0`, `Year Remod Add contra la fuente` | 0 ceros o vacíos; 0 diferencias (1.569 sustituciones por `Year Built`) | Aprobado | Notebook; §5.4 |
| Habitaciones y baños | `Agregación de FloorDetail por PID` | 0 diferencias en `bedroom`, `full_bath` y `half_bath` | Aprobado | Notebook; §5.2 |
| Mes y año de venta | `Mes y año derivados de Sale Date` | 0 diferencias | Aprobado | Notebook; §5.3 |
| Transformaciones opcionales | `Opcional: Neighborhood`, `Condition 1`, `Condition 2`, `Lot Shape` | Las cuatro columnas usan los códigos de forma completa | Aprobado | Notebook; §5.7 |
| Variables de calidad | `Códigos de calidad derivados de TypeQuality` | 0 diferencias en los cuatro campos | Aprobado | Notebook; §5.5 |
| MongoDB: cardinalidad | `Cardinalidad de garage`, `pool`, `bsmt`, `misc` | 2.773, 13, 2.851 y 106 documentos; 0 `PID` duplicados o ausentes | Aprobado | Notebook; §3.3 |
| MongoDB: valores | `Valores de … por PID` | 0 diferencias en 22 campos (64.460 celdas), incluidos los `NA` y `0` por documento o campo ausente | Aprobado | Notebook; §5.6 |
| Filas por unión | `verificacion_complementaria.py`, parte 1 | 2.930 filas antes y después de cada una de las 7 uniones; sin agregar `floordetail` serían 4.182 | Aprobado | §7.3 |
| Campos de copia directa | `verificacion_complementaria.py`, parte 2 | 0 diferencias en 43 campos | Aprobado | §7.3 |
| Última ejecución del pipeline | Monitoreo de ADF | `pl_ames_etl` en *Succeeded* el 28/11/2026, 4 min 11 s; `sinkSalida` escribió 2.930 filas | Aprobado | Figuras 22 y 23 |
| Formato del archivo | Inspección de `out/salida.csv` | Separador `,`; UTF-8 sin BOM (solo caracteres ASCII); fin de línea CRLF; sin comillas | Informativo | [`out/out.md`](out/out.md) |

Resumen del notebook por criterio de la rúbrica: dimensiones 4/4, ausencia de nulos 3/3, nombres de columnas 3/3, transformaciones obligatorias 5/5, transformaciones opcionales 4/4, variables de calidad 1/1 y extracción de MongoDB 8/8. Ninguna prueba quedó como `NO EVALUADO`.

### 7.3 Conteos de la verificación complementaria

Salida de `python notebooks/verificacion_complementaria.py` (28/11/2026):

```text
unión    derecha       filas der.  antes  después con registro sin registro
jDb      amesdbtemp          2930   2930     2930         2930            0
jSale    saleproperty        2930   2930     2930         2930            0
jFloor   aggFloor            2930   2930     2930         2930            0
jGarage  garage              2773   2930     2930         2773          157
jBsmt    bsmt                2851   2930     2930         2851           79
jPool    pool                  13   2930     2930           13         2917
jMisc    misc                 106   2930     2930          106         2824

Contrafactual: unir floordetail sin agregar daría 4182 filas en lugar de 2930.

2. Campos de copia directa comparados por PID: 43; con diferencias: ninguno
```

Estos conteos coinciden con los que ADF calculó en cada transformación (tabla de §4), pero se obtienen sin acceso a Azure. El script usa `validate="one_to_one"` en cada unión, así que falla si alguna fuente derecha tuviera un `PID` repetido.

Origen de las 13.315 celdas `NA` de la salida: 6.779 son de MongoDB (§5.6). Las otras 6.536 vienen de las fuentes: `alley` (2.732), `fence` (2.358) y `fireplace_qu` (1.422) ya traen `NA` como texto, y `mas_vnr_type` (23) y `electrical` (1) son `NULL` de Neon convertidos.

### 7.4 Errores encontrados y correcciones

Ninguna prueba falló sobre la versión final de `salida.csv`, así que no hubo correcciones posteriores a la validación. Los errores aparecieron durante la construcción del pipeline y están en la bitácora de §6.5, con síntoma, causa, corrección y evidencia.

Tres particularidades de las fuentes se conservaron a propósito y no son errores del ETL: el `PID 1007100110` de 10 dígitos (§3.1), la remodelación anterior a la construcción del `PID 907194160` (§5.4) y el `NA` textual de `Garage Qual` y `Garage Cond` del `PID 903426160` (§3.3).

---

## 8. Tecnologías utilizadas

| Tecnología | Función en el proyecto | Dónde se describe |
|---|---|---|
| Azure Data Factory (`adf-ames-icesi`) | Orquestación e integración: 3 pipelines, 1 Data Flow con 10 fuentes y 33 transformaciones, 4 linked services y 6 datasets (uno sin uso) | §4–§6; [2], [5]–[7] |
| Azure Blob Storage (`ames1`) | Zona de aterrizaje `raw` (CSV base y copias de MongoDB) y contenedor `out` para `salida.csv` | §6.2, §6.3 |
| PostgreSQL en Neon (`amesDB`) | Fuente relacional: 3 tablas de datos y 3 catálogos, leídos con el conector de Azure Database for PostgreSQL | §3.2; [4], [8] |
| pgAdmin | Consultas de perfilado sobre Neon: conteos, cardinalidad, nulos e integridad referencial | §3.2, Figuras 1–7 |
| MongoDB Atlas (base `test`) | Fuente documental: colecciones `garage`, `bsmt`, `pool` y `misc`, leídas con la actividad Copy | §3.3; [3], [9] |
| GitHub | Control de versiones; integración Git de ADF (rama `main`, carpeta `pipelines/`); origen HTTP del CSV para `pl_ingesta_csv_raw` | §6 |
| Python, pandas y Jupyter | Perfilado del CSV y de los JSON, notebook de validación y verificación complementaria | §3.1, §3.3, §7 |
| Markdown y Mermaid | Reporte, README, descripción de la salida y diagrama del flujo de integración, que GitHub muestra renderizados | §4, este reporte |

---

## 9. Resultados, limitaciones y reproducibilidad

### 9.1 Resultado

La ejecución `4464789c-231e-401c-97c3-ead92123d28e` de `pl_ames_etl` (28/11/2026, 10:49, *Succeeded*) produjo `out/salida.csv`: 2.930 filas × 81 columnas en `snake_case`, una por propiedad. Pasó las 28 pruebas del notebook y la verificación complementaria, con 0 diferencias frente a las fuentes en los 81 campos (§7).

### 9.2 Versión de las fuentes y parámetros

- **CSV:** `sources/AmesProperty.csv`, leído por HTTP desde la rama `main` de este repositorio en el momento de la ejecución.
- **Neon y MongoDB Atlas:** la base `amesDB` y la base `test` en su estado del 28/11/2026. Los dumps `sources/scriptDatos/*.sql` y los JSON `sources/mongoCollections/*.json`, base de la validación local, coinciden en conteos con lo leído en línea: 2.930, 2.930 y 4.182 filas en Neon (Figura 1) y 2.773, 13, 2.851 y 106 documentos en MongoDB (Figura 19).

| Parámetro (no sensible) | Valor |
|---|---|
| Factoría y región | `adf-ames-icesi`, North Central US |
| Origen del CSV | `ls_http_github` → `sources/AmesProperty.csv` (rama `main`) |
| CSV en `raw` | `raw/ames/AmesProperty.csv`, separador `;` |
| Copias de MongoDB | `raw/mongo/<coleccion>.csv`, separador `,`, `quoteAllText = true` |
| Colecciones y mapeos | Valor por defecto del parámetro `colecciones` de `pl_copia_mongo_raw` |
| Tablas de Neon | `ds_neon_tabla` con `tabla` = `amesdbtemp`, `saleproperty`, `floordetail`, `typequality`, `mszoning` |
| Salida | `out/salida/salida.csv`, separador `,`, archivo único |
| Cómputo del Data Flow | General, 8 núcleos |

### 9.3 Reproducción

1. **Generar la salida** en ADF con *Trigger now* sobre `pl_ames_etl` y descargar `out/salida/salida.csv` (pasos en §6.4).
2. **Validarla** desde la raíz del repositorio:

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install pandas jupyter
jupyter nbconvert --to notebook --execute --inplace notebooks/validar_salida_ames.ipynb
python notebooks/verificacion_complementaria.py
```

| Artefacto | Ubicación |
|---|---|
| JSON de linked services, datasets, pipelines y Data Flow | [`pipelines/`](pipelines/) ([índice](pipelines/pipelines.md)) |
| Salida final y su descripción | [`out/salida.csv`](out/salida.csv), [`out/out.md`](out/out.md) |
| Notebook ejecutado y verificación complementaria | [`notebooks/`](notebooks/) |
| Evidencias de ADF y de Neon | [`ss_adf/`](ss_adf/README.md), [`ss_sql/`](ss_sql/) |

La salida guardada del notebook muestra la raíz del repositorio como `.` en lugar de la ruta de la máquina donde se ejecutó.

### 9.4 Limitaciones conocidas

- **Mapeo de MongoDB atado al tipo.** La copia lee los numéricos con `['$numberLong']`. Si un documento guardara un número como `Int32` o `Double` (`$numberInt` o `$numberDouble`), la ruta no lo encontraría, la celda quedaría vacía y `drvNulosMongo` la convertiría en `0` sin ningún error. Hoy no ocurre, porque todos los numéricos son `$numberLong` (§3.3). El notebook lo detectaría al comparar con los JSON; el pipeline por sí solo, no.
- **Campos fijos.** Un campo nuevo en una colección no llega a la salida si no se edita el parámetro `colecciones`.
- **Dependencia de la rama `main`.** El CSV se lee de la rama `main` del repositorio público: un cambio en ese archivo altera la siguiente ejecución, y si el repositorio se volviera privado, `ls_http_github` (anónimo) dejaría de funcionar.
- **Validación contra copias locales.** El notebook y el script comparan con los dumps y JSON de `sources/`, no con Neon y Atlas en línea. Si los datos en línea cambiaran, no lo detectarían.
- **Escritura en una sola partición.** Basta para 2.930 filas (11 s en el sink), pero serializa la escritura con volúmenes mayores.
- **Operación manual.** La ejecución se lanza con *Trigger now*; no hay disparador programado ni alertas.
- **Credenciales.** Están cifradas dentro de los linked services de ADF, no en Azure Key Vault.
- **Recurso sin uso.** `ds_blob_json` quedó de una versión anterior.

### 9.5 Verificaciones no ejecutadas

- No hay capturas de MongoDB Atlas (clúster y colecciones) en el repositorio. El conteo de documentos en Atlas se respalda con la copia de ADF (Figura 19).
- La comparación de valores contra Neon y Atlas en línea no se automatizó, porque requeriría credenciales en el entorno de validación. Se usaron las copias locales de `sources/`.

### 9.6 Revisión de secretos

Se revisaron los archivos versionados y todo el historial de Git en busca de contraseñas, claves de cuenta de almacenamiento, tokens SAS y cadenas de conexión con contraseña: 0 coincidencias. Los JSON de `pipelines/linkedService/` contienen servidor, base de datos y usuario, más una referencia `encryptedCredential` que ADF resuelve internamente; las contraseñas no salen de la factoría. Las 23 capturas de `ss_adf/` y `ss_sql/` están recortadas y no muestran cadenas de conexión ni credenciales.

---

## 10. Conclusiones y lecciones aprendidas

**Sobre el objetivo.** El pipeline produjo `salida.csv` con 2.930 filas, una por propiedad, y sus 81 campos coinciden por `PID` con las fuentes (§7). Lo determinante para lograrlo no fue la cantidad de transformaciones, sino tres decisiones de integración:

1. **Fijar el universo antes de unir.** Con el CSV como lista base y todas las uniones *left outer*, el número de filas quedó determinado desde el principio: las uniones solo podían agregar columnas.
2. **Revisar la cardinalidad del lado derecho de cada unión.** `floordetail` tiene 4.182 filas para 2.930 propiedades. Unirla sin `aggFloor` habría duplicado 1.252 propiedades sin que ADF mostrara ningún error. La misma revisión confirmó que las colecciones de MongoDB tienen `PID` únicos y no necesitaban agregación.
3. **Aplicar la regla de faltantes después de unir.** Para las propiedades sin documento en MongoDB, el nulo nace en la unión. Con `drvNulosMongo` al final, una sola transformación cubrió el documento ausente y el campo ausente sin tocar los ceros válidos.

**Diferencias entre fuentes.** Cada tecnología trajo su propio problema de representación. En el CSV, el separador `;` y un valor con coma. En PostgreSQL, calidades como identificadores, un booleano (`Central Air`) y un espacio final en `'WD '`. En MongoDB, enteros como objetos `$numberLong` y datos faltantes como campos inexistentes, no como `null`. Ninguno impedía que el pipeline terminara: se habrían propagado en silencio a la salida. Se detectaron perfilando cada fuente antes de diseñar (§3), no al final.

**Errores y cómo se resolvieron.** Los más difíciles fueron los de conectividad y tipos, porque el síntoma no apuntaba a la causa. El error `26000` de Neon venía del *pooler*, no de las consultas. `JsonUnsupportedHierarchicalComplexValue` en `PID` venía del formato Extended JSON, no del dato. En ambos casos la corrección fue pequeña (cambiar de endpoint, cambiar la ruta del mapeo), pero encontrarla exigió leer la documentación de cada conector [3], [8], [9]. La bitácora completa está en §6.5. Sobre la versión final, el notebook no encontró errores.

**Qué haríamos diferente.**

- **Validar dentro del pipeline, no solo después.** Una transformación *Assert* en el Data Flow que falle si hay `PID` duplicados o si el número de filas no es 2.930 detendría una salida defectuosa antes de escribirla.
- **Hacer el mapeo de MongoDB tolerante al tipo.** Así un cambio de `Int64` a `Int32` no se convertiría en un `0` silencioso (§9.4).
- **Versionar cada salida y validarla automáticamente.** Guardar cada `salida.csv` con su run ID y ejecutar el notebook en cada una (por ejemplo, con GitHub Actions al subir el archivo) conservaría la trazabilidad entre versiones.
- **Llevar las credenciales a Azure Key Vault** y programar la ejecución con un disparador.

**Aprendizajes técnicos.**

- Que un pipeline termine en *Succeeded* solo prueba que no hubo excepciones. La corrección de la salida se demuestra comparando por fila contra las fuentes.
- En un Data Flow, la posición de una regla importa tanto como la regla: el mismo `iifNull` aplicado antes de las uniones no habría cubierto las propiedades sin documento.
- "Faltante" no es una sola cosa. Documento ausente, campo ausente, `NA` escrito en la fuente y cero válido son casos distintos que hay que contar por separado (§3.3, §5.6).

**Aprendizajes de coordinación.** Dividir el trabajo por fuente y por sección del reporte permitió avanzar en paralelo. La integración Git de ADF deja los cambios del pipeline en commits propios dentro de `pipelines/`, separados de los del reporte y las evidencias, y el historial quedó lineal, sin commits de merge. El costo de esa división apareció al consolidar: las cifras de una sección dependían de otra (por ejemplo, la cobertura de MongoDB de §3.3 y los conteos de §4). Antes de cerrar el reporte hubo que verificar que todas vinieran de la misma ejecución (`4464789c-…`) y de las mismas fuentes.

---

## 11. Referencias y anexos

### Referencias

[1] D. De Cock, "Ames, Iowa: Alternative to the Boston Housing Data as an End of Semester Regression Project," *Journal of Statistics Education*, vol. 19, no. 3, 2011, doi: 10.1080/10691898.2011.11889627.

[2] Microsoft, "Mapping data flows - Azure Data Factory," Microsoft Learn. [En línea]. Disponible: https://learn.microsoft.com/en-us/azure/data-factory/concepts-data-flow-overview. Consultado: 28-nov-2026.

[3] Microsoft, "Copy data from or to MongoDB Atlas - Azure Data Factory & Azure Synapse," Microsoft Learn. [En línea]. Disponible: https://learn.microsoft.com/en-us/azure/data-factory/connector-mongodb-atlas. Consultado: 28-nov-2026.

[4] Microsoft, "Copy and transform data in Azure Database for PostgreSQL - Azure Data Factory & Azure Synapse," Microsoft Learn. [En línea]. Disponible: https://learn.microsoft.com/en-us/azure/data-factory/connector-azure-database-for-postgresql. Consultado: 28-nov-2026.

[5] Microsoft, "Join transformation in mapping data flow," Microsoft Learn. [En línea]. Disponible: https://learn.microsoft.com/en-us/azure/data-factory/data-flow-join. Consultado: 28-nov-2026.

[6] Microsoft, "Aggregate transformation in mapping data flow," Microsoft Learn. [En línea]. Disponible: https://learn.microsoft.com/en-us/azure/data-factory/data-flow-aggregate. Consultado: 28-nov-2026.

[7] Microsoft, "Details and usage for all mapping data flow Functions," Microsoft Learn. [En línea]. Disponible: https://learn.microsoft.com/en-us/azure/data-factory/data-flow-expressions-usage. Consultado: 28-nov-2026.

[8] Neon, "Connection pooling," Neon Docs. [En línea]. Disponible: https://neon.com/docs/connect/connection-pooling. Consultado: 28-nov-2026.

[9] MongoDB, "MongoDB Extended JSON (v2)," MongoDB Docs. [En línea]. Disponible: https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/. Consultado: 28-nov-2026.

### Anexos

| Anexo | Contenido | Ubicación |
|---|---|---|
| A | Consultas de perfilado en Neon y sus resultados | [`ss_sql/`](ss_sql/), Figuras 1–7 |
| B | Catálogo de capturas de ADF con lo que demuestra cada una | [`ss_adf/README.md`](ss_adf/README.md) |
| C | Exportación JSON del pipeline (linked services, datasets, pipelines y Data Flow) | [`pipelines/`](pipelines/) |
| D | Diccionario de los 81 campos de la salida | [`out/out.md`](out/out.md) |
| E | Notebook de validación ejecutado, con sus salidas | [`notebooks/validar_salida_ames.ipynb`](notebooks/validar_salida_ames.ipynb) |
| F | Verificación complementaria: filas por unión y campos de copia directa | [`notebooks/verificacion_complementaria.py`](notebooks/verificacion_complementaria.py) |
