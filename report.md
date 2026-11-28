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

> `[Pendiente completar por P3: perfilado de sources/AmesProperty.csv y evidencias]`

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

> `[Pendiente completar por P3]`

### 5.5 Variables de calidad y catálogos

Se comprobó previamente en Neon que no existen códigos huérfanos en `amesdbtemp` respecto a `typequality`, `mszoning` y `mssubclass` (Figura 7). `[Pendiente documentar los Lookups implementados en ADF y su validación por PID.]`

### 5.6 Datos ausentes de MongoDB

> `[Pendiente completar por P4]`

### 5.7 Transformaciones opcionales

> `[Pendiente completar por P3]`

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
