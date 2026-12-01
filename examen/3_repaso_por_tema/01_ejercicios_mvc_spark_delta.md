# Bloque 1 — Ejercicios prácticos de MVC con PySpark y Delta Lake

> **Cómo usar este cuaderno:** Los 15 ejercicios están ordenados de menor a mayor dificultad (**★ fácil**, **★★ medio**, **★★★ difícil**) y replican el formato del profesor (`# EjX` + `print("EjX")`, arquitectura MVC estricta, rutas relativas).
>
> - **Antes de desplegar la solución**, intenta resolver cada ejercicio en tu proyecto local usando la plantilla MVC de [01_mvc_spark_delta.md](01_mvc_spark_delta.md).
> - Todas las soluciones están **verificadas en ejecución real con PySpark `4.0.1` + Delta Lake `4.0.1`**.
> - Los ejercicios que usan el lago generado en `data/lake/gold/` solo lo **leen**; escribe siempre tus salidas de práctica en una carpeta propia (p. ej. `data/practica_examen/`) para no alterar los datos de tu proyecto principal.

---

## Mapa rápido de ejercicios

| Ejercicio | Nivel | Tema principal | Datos |
| :--- | :---: | :--- | :--- |
| [Ej1](#ej1--montar-el-esqueleto-mvc-desde-cero-y-verificar-spark--delta) | ★ | Esqueleto MVC, `SparkSession` + Delta, `StructType` | Sintético en memoria |
| [Ej2](#ej2--ingesta-de-csv-a-bronze-en-parquet-append-y-column-pruning) | ★ | CSV crudo, Bronze Parquet, `append` vs. `overwrite`, column pruning | `data/raw/sentimiento_ibex.csv` |
| [Ej3](#ej3--lectura-de-json-multilínea-y-esquema-explícito-structtype) | ★ | JSON `multiLine`, `StructType`, `regexp_replace` de sufijo `.MC` | `data/raw/companies.json` |
| [Ej4](#ej4--conversión-parquet--delta-converttodelta-y-_delta_log) | ★ | `convertToDelta` con backticks, `_delta_log`, `history()` | Bronze del Ej2 |
| [Ej5](#ej5--carga-incremental-idempotente-con-merge-upsert) | ★★ | `MERGE` (`whenMatchedUpdateAll` + `whenNotMatchedInsertAll`), idempotencia | Sintético (2 lotes) |
| [Ej6](#ej6--schema-enforcement-mergeschema-update-delete-time-travel-y-restore) | ★★ | Schema enforcement, `mergeSchema`, `UPDATE`, `DELETE`, `versionAsOf`, `RESTORE` | Tabla Delta del Ej5 |
| [Ej7](#ej7--capa-silver-del-csv-real-de-sentimiento) | ★★ | Normalización `initcap(trim)`, tipado `to_date`/`try_cast`, deduplicación por clave | Bronze del Ej4 (real) |
| [Ej8](#ej8--limpieza-integral-de-un-csv-sucio-comas-vacíos-es--en-fechas-mixtas-outliers) | ★★ | Comas decimales, vacíos/N/A, mapeo ES→EN (`create_map`), fechas mixtas, outliers | Script generador incluido |
| [Ej9](#ej9--de-formato-ancho-a-largo-con-unpivot-wide--long) | ★★ | `unpivot` (Wide → Long), limpieza de sufijo y nulos | Script generador incluido |
| [Ej10](#ej10--auditoría-de-cruces-con-left_anti-precios-vs-sentimiento) | ★★ | `left_anti` bidireccional, diagnóstico de huecos y justificación de `left join` | Silver Ej7 + Gold (solo lectura) |
| [Ej11](#ej11--construcción-del-modelo-en-estrella-en-gold-hecho--3-dimensiones) | ★★ | `dim_fecha`, `dim_empresa`, `dim_sector`, `hecho_cotizacion`, `overwriteSchema` | Silver Ej7 + Gold (solo lectura) |
| [Ej12](#ej12--funciones-ventana-lag-media-móvil-y-ranking-diario) | ★★ | `Window.partitionBy().orderBy()`, `lag`, `rowsBetween`, `dense_rank`, `mergeSchema` | Gold del Ej11 |
| [Ej13](#ej13--variación-acumulada-cuartiles-approxquantile-y-cambios--8-) | ★★★ | `row_number`, `when`/`otherwise` en 5 categorías, `approxQuantile`, cambios > 8 % | Gold del Ej12 |
| [Ej14](#ej14--optimize-y-exportación-a-parquet-con-coalesce1-para-power-bi) | ★★★ | `optimize().executeCompaction()`, `coalesce(1)`, verificación de ficheros | Gold del Ej12 |
| [Ej15](#ej15--simulacro-integrador-de-examen-de-csv-sucio-a-gold-exportado) | ★★★ | Pipeline completo MVC (Bronze → MERGE → Silver → Anti-join → Gold → Export) | Script generador incluido |

---

## Bloque A — Fundamentos MVC, Ingesta y Bronze (★)

### Ej1 — Montar el esqueleto MVC desde cero y verificar Spark + Delta

**Nivel:** ★ Fácil · **Datos:** sintéticos en memoria

#### Enunciado
Crea desde cero la estructura MVC mínima del proyecto (`src/config/paths.py`, `src/config/spark_session.py`, `src/models/delta_lake.py`, `src/views/console_view.py`, `src/controllers/practice_controller.py` y `main.py`) respetando las normas de la asignatura (rutas relativas, módulo propio para la `SparkSession` con Delta Lake, separación de capas y etiquetado `# Ej1` + `print("Ej1")`).

- **Ej1-a:** Crea un método en un modelo que construya un DataFrame de prueba con 2 cotizaciones (`BBVA.MC` y `IBE.MC`) utilizando un `StructType` explícito donde `Ticker`, `Date` y `Close` **no admitan nulos** y `Volume` **sí admita nulos**. Muestra la versión de Spark, el número de filas, el esquema y las 2 filas. Justifica por consola por qué `Volume` permite nulos y el resto no.

<details>
<summary>Pistas</summary>

1. En `src/config/spark_session.py`, recuerda fijar `PYSPARK_PYTHON` y `PYSPARK_DRIVER_PYTHON` a `sys.executable`, y envolver el builder con `configure_spark_with_delta_pip(builder).getOrCreate()`.
2. En `StructField(nombre, tipo, nullable)`: `False` significa "no permite nulos" y `True` "permite nulos".
3. Si construyes la fecha desde texto `"2026-09-14"`, conviértela con `F.to_date("Date")` o pasa objetos `datetime.date(2026, 9, 14)` directamente al `StructField("Date", DateType(), False)`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/stock_data.py`)
```python
from datetime import date
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DateType, DoubleType, LongType, StringType, StructField, StructType


class StockDataModel:
    ESQUEMA_PRUEBA = StructType([
        StructField("Ticker", StringType(), False),
        StructField("Date", DateType(), False),
        StructField("Close", DoubleType(), False),
        StructField("Volume", LongType(), True),
    ])

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def crear_df_prueba(self) -> DataFrame:
        filas = [
            ("BBVA.MC", date(2026, 9, 14), 11.45, 8500000),
            ("IBE.MC", date(2026, 9, 14), 13.20, None),
        ]
        return self.spark.createDataFrame(filas, schema=self.ESQUEMA_PRUEBA)
```

#### Vista (`src/views/console_view.py`)
```python
from pyspark.sql import DataFrame


class ConsoleView:
    @staticmethod
    def mostrar_mensaje(texto: str) -> None:
        print(texto)

    @staticmethod
    def mostrar_esquema(df: DataFrame) -> None:
        df.printSchema()

    @staticmethod
    def mostrar_dataframe(df: DataFrame, num_filas: int = 5, truncar: bool = False) -> None:
        df.show(num_filas, truncate=truncar)

    @staticmethod
    def mostrar_justificacion_nulos() -> None:
        print("Ticker y Date: no nulos porque forman la clave primaria de la cotización.")
        print("Close: no nulo porque toda sesión cotizada tiene precio de cierre.")
        print("Volume: nulo permitido porque puede no haber negociación o producirse una suspensión.")
```

#### Controlador (`src/controllers/practice_controller.py`) y `main.py`
```python
# En PracticeController
def ejecutar_ej1a(self) -> None:
    df = self.stock_model.crear_df_prueba()
    self.view.mostrar_mensaje(f"Spark v{self.spark.version} | Filas prueba: {df.count()}")
    self.view.mostrar_esquema(df)
    self.view.mostrar_dataframe(df, num_filas=5)
    self.view.mostrar_justificacion_nulos()
```

```python
# En main.py
# Ej1-a
print("Ej1-a")
controller.ejecutar_ej1a()
```

#### Salida esperada
```text
Ej1-a
Spark v4.0.1 | Filas prueba: 2
root
 |-- Ticker: string (nullable = false)
 |-- Date: date (nullable = false)
 |-- Close: double (nullable = false)
 |-- Volume: long (nullable = true)

+-------+----------+-----+-------+
|Ticker |Date      |Close|Volume |
+-------+----------+-----+-------+
|BBVA.MC|2026-09-14|11.45|8500000|
|IBE.MC |2026-09-14|13.2 |NULL   |
+-------+----------+-----+-------+

Ticker y Date: no nulos porque forman la clave primaria de la cotización.
Close: no nulo porque toda sesión cotizada tiene precio de cierre.
Volume: nulo permitido porque puede no haber negociación o producirse una suspensión.
```

</details>

---

### Ej2 — Ingesta de CSV a Bronze en Parquet, `append` y Column Pruning

**Nivel:** ★ Fácil · **Datos:** `data/raw/sentimiento_ibex.csv`

#### Enunciado
- **Ej2-a:** Lee `data/raw/sentimiento_ibex.csv` (`sep=";"`, `header=True`) sin usar `inferSchema`. Muestra el esquema y las 5 primeras filas, y comenta por consola por qué todas las columnas llegan como `string`.
- **Ej2-b:** Guarda el DataFrame crudo en la capa bronze en formato Parquet (`bronze/sentimiento`) en modo `overwrite`. Muestra cuántas filas se han escrito.
- **Ej2-c:** Repite la escritura del Ej2-b en modo `append`, muestra el número de filas antes y después, y comenta qué ha ocurrido. A continuación, lee del Parquet **únicamente** las columnas `Fecha` y `Sentimiento` (column pruning), muestra 5 filas y comenta la ventaja de hacerlo en Parquet.

<details>
<summary>Pistas</summary>

1. Crea `SentimentDataModel.leer_csv(ruta)` para leer el CSV y reutiliza `DeltaLakeModel.escribir_parquet(...)` y `leer_parquet(...)`.
2. Para column pruning en Spark sobre Parquet basta con `spark.read.parquet(ruta).select("Fecha", "Sentimiento")`: el optimizador Catalyst empuja la proyección al lector Parquet.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/sentiment_data.py`)
```python
from pyspark.sql import DataFrame, SparkSession


class SentimentDataModel:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def leer_csv(self, ruta: str) -> DataFrame:
        return self.spark.read.option("header", True).option("sep", ";").csv(ruta)
```

#### Controlador (`src/controllers/practice_controller.py`)
```python
def ejecutar_ej2a(self) -> None:
    df = self.sentiment_model.leer_csv(SENTIMIENTO_CSV_PATH)
    self.view.mostrar_esquema(df)
    self.view.mostrar_dataframe(df, num_filas=5)
    self.view.mostrar_mensaje(
        "Todas las columnas llegan como string porque un CSV es texto plano y no guarda tipos."
    )

def ejecutar_ej2b(self) -> None:
    df = self.sentiment_model.leer_csv(SENTIMIENTO_CSV_PATH)
    self.lake.escribir_parquet(df, BRONZE_PATH_SENTIMIENTO, modo="overwrite")
    self.view.mostrar_mensaje(f"Filas escritas en bronze/sentimiento: {df.count()}")

def ejecutar_ej2c(self) -> None:
    antes = self.lake.leer_parquet(BRONZE_PATH_SENTIMIENTO).count()
    df = self.sentiment_model.leer_csv(SENTIMIENTO_CSV_PATH)
    self.lake.escribir_parquet(df, BRONZE_PATH_SENTIMIENTO, modo="append")
    despues = self.lake.leer_parquet(BRONZE_PATH_SENTIMIENTO).count()
    self.view.mostrar_antes_despues(antes, despues)
    self.view.mostrar_mensaje(
        "Las filas se duplican: Parquet es inmutable y append añade ficheros nuevos sin detectar duplicados."
    )
    df_pruned = self.lake.leer_parquet(BRONZE_PATH_SENTIMIENTO).select("Fecha", "Sentimiento")
    self.view.mostrar_dataframe(df_pruned, num_filas=5)
    self.view.mostrar_mensaje(
        "Parquet es columnar: al seleccionar 2 columnas Spark solo lee esos column chunks (column pruning), reduciendo I/O y memoria."
    )
```

#### Salida esperada
```text
Ej2-a
root
 |-- Fecha: string (nullable = true)
 |-- Sector: string (nullable = true)
 |-- Sentimiento: string (nullable = true)
...
Ej2-b
Filas escritas en bronze/sentimiento: 14652
Ej2-c
Filas antes: 14652 | Filas después: 29304
Las filas se duplican: Parquet es inmutable y append añade ficheros nuevos sin detectar duplicados.
...
```

</details>

---

### Ej3 — Lectura de JSON multilínea y esquema explícito (`StructType`)

**Nivel:** ★ Fácil · **Datos:** `data/raw/companies.json`

#### Enunciado
- **Ej3:** Lee `data/raw/companies.json` directamente con PySpark usando `.option("multiLine", True)` y un `StructType` explícito para los campos `ticker` y `name`. Renombra las columnas a `Ticker` y `Nombre`, añade una nueva columna `Ticker_Corto` eliminando el sufijo `.MC`, guarda el resultado en `bronze/empresas_json` en formato **Delta** (`overwrite`) y muestra cuántas empresas hay y las 3 primeras filas.

<details>
<summary>Pistas</summary>

1. `companies.json` es un array JSON distribuido en varias líneas: sin `.option("multiLine", True)` Spark genera `_corrupt_record`.
2. Para quitar `.MC` al final de la cadena usa `F.regexp_replace(F.col("Ticker"), r"\.MC$", "")`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/company_data.py`)
```python
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType


class CompanySparkModel:
    ESQUEMA = StructType([
        StructField("ticker", StringType(), False),
        StructField("name", StringType(), False),
    ])

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def leer_empresas_json(self, ruta: str) -> DataFrame:
        return (
            self.spark.read
            .option("multiLine", True)
            .schema(self.ESQUEMA)
            .json(ruta)
            .withColumnRenamed("ticker", "Ticker")
            .withColumnRenamed("name", "Nombre")
            .withColumn("Ticker_Corto", F.regexp_replace(F.col("Ticker"), r"\.MC$", ""))
        )
```

#### Controlador
```python
def ejecutar_ej3(self) -> None:
    df = self.company_model.leer_empresas_json(COMPANIES_JSON_PATH)
    self.lake.escribir_delta(df, BRONZE_PATH_EMPRESAS_JSON, modo="overwrite")
    self.view.mostrar_mensaje(f"Empresas cargadas: {self.lake.contar_filas(BRONZE_PATH_EMPRESAS_JSON)}")
    self.view.mostrar_dataframe(self.lake.leer_delta(BRONZE_PATH_EMPRESAS_JSON), num_filas=3)
```

#### Salida esperada
```text
Ej3
Empresas cargadas: 36
+-------+---------+------------+
|Ticker |Nombre   |Ticker_Corto|
+-------+---------+------------+
|IBE.MC |Iberdrola|IBE         |
|REP.MC |Repsol   |REP         |
|NTGY.MC|Naturgy  |NTGY        |
+-------+---------+------------+
only showing top 3 rows
```

</details>

---

## Bloque B — Operaciones Transaccionales con Delta Lake (★–★★)

### Ej4 — Conversión Parquet → Delta (`convertToDelta`) y `_delta_log`

**Nivel:** ★ Fácil · **Datos:** carpeta Parquet `bronze/sentimiento` del Ej2

#### Enunciado
- **Ej4:** Convierte la carpeta `bronze/sentimiento` (que es Parquet puro tras el Ej2) en una tabla Delta **sin reescribir los ficheros de datos**. Muestra su historial (`version`, `timestamp`, `operation`), comprueba mediante código qué ficheros han aparecido en `_delta_log` y explica por consola qué hace la operación `CONVERT`.

<details>
<summary>Pistas</summary>

1. Usa `DeltaTable.convertToDelta(spark, f"parquet.`{ruta}`")` con **backticks** y sin espacios dentro.
2. Usa `os.listdir(Path(ruta) / "_delta_log")` para comprobar que existe `00000000000000000000.json`.

</details>

<details>
<summary>Solución</summary>

#### Controlador (reutilizando `DeltaLakeModel`)
```python
from pathlib import Path
import os

def ejecutar_ej4(self) -> None:
    self.lake.convertir_a_delta(BRONZE_PATH_SENTIMIENTO)
    self.view.mostrar_dataframe(self.lake.historial(BRONZE_PATH_SENTIMIENTO), num_filas=10)
    log_files = sorted(os.listdir(Path(BRONZE_PATH_SENTIMIENTO) / "_delta_log"))
    tiene_v0 = "00000000000000000000.json" in log_files
    self.view.mostrar_mensaje(f"Commit inicial 00000000000000000000.json presente: {tiene_v0}")
    self.view.mostrar_mensaje(
        "CONVERT crea la carpeta _delta_log registrando el esquema y los ficheros Parquet existentes sin reescribir datos."
    )
```

#### Salida esperada
```text
Ej4
+-------+-----------------------+---------+
|version|timestamp              |operation|
+-------+-----------------------+---------+
|0      |2026-11-23 10:38:25.011|CONVERT  |
+-------+-----------------------+---------+

Commit inicial 00000000000000000000.json presente: True
CONVERT crea la carpeta _delta_log registrando el esquema y los ficheros Parquet existentes sin reescribir datos.
```

</details>

---

### Ej5 — Carga incremental idempotente con `MERGE` (upsert)

**Nivel:** ★★ Medio · **Datos:** sintéticos (2 lotes generados en el modelo)

#### Enunciado
- **Ej5:** Crea una tabla Delta inicial `bronze/cotizaciones_ej5` con 3 filas (`BBVA.MC` días `2026-09-01` y `2026-09-02` con cierre `10.80`; `SAN.MC` día `2026-09-01`). Luego construye un segundo lote que contiene:
  - Una **corrección** de `BBVA.MC` el `2026-09-02` (`Close = 10.95`, `Volume = 1250000`).
  - Dos filas **nuevas** (`BBVA.MC` el `2026-09-03` y `SAN.MC` el `2026-09-02`).
  
  Implementa `merge_upsert(nuevos, ruta, claves)` en `DeltaLakeModel` por clave `["Ticker", "Date"]` usando `whenMatchedUpdateAll()` y `whenNotMatchedInsertAll()`. Ejecuta el `MERGE` **dos veces consecutivas**, muestra el conteo inicial, tras el 1.er `MERGE` y tras el 2.º `MERGE`, muestra la tabla final ordenada y comenta por qué es idempotente.

<details>
<summary>Pistas</summary>

1. Construye la condición dinámicamente: `" AND ".join(f"d.{c} = n.{c}" for c in claves)`.
2. Aplica `nuevos.dropDuplicates(claves)` antes del `merge` como buena práctica para evitar fallos si el lote entrante trae claves repetidas.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`DeltaLakeModel.merge_upsert` + generador de lotes en `StockDataModel`)
```python
# En DeltaLakeModel
def merge_upsert(self, nuevos: DataFrame, ruta: str, claves: list[str]) -> None:
    condicion = " AND ".join(f"d.{c} = n.{c}" for c in claves)
    destino = DeltaTable.forPath(self.spark, ruta)
    (
        destino.alias("d")
        .merge(nuevos.dropDuplicates(claves).alias("n"), condicion)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# En StockDataModel
def generar_lotes_ej5(self) -> tuple[DataFrame, DataFrame]:
    esquema = StructType([
        StructField("Ticker", StringType(), False),
        StructField("Date", StringType(), False),
        StructField("Close", DoubleType(), False),
        StructField("Volume", LongType(), True),
    ])
    lote1 = self.spark.createDataFrame([
        ("BBVA.MC", "2026-09-01", 10.50, 1000000),
        ("BBVA.MC", "2026-09-02", 10.80, 1200000),
        ("SAN.MC", "2026-09-01", 4.50, 2500000),
    ], schema=esquema).withColumn("Date", F.to_date("Date"))

    lote2 = self.spark.createDataFrame([
        ("BBVA.MC", "2026-09-02", 10.95, 1250000),  # corrección
        ("BBVA.MC", "2026-09-03", 11.10, 1100000),  # nueva
        ("SAN.MC", "2026-09-02", 4.62, 2600000),    # nueva
    ], schema=esquema).withColumn("Date", F.to_date("Date"))
    return lote1, lote2
```

#### Controlador
```python
def ejecutar_ej5(self) -> None:
    lote1, lote2 = self.stock_model.generar_lotes_ej5()
    self.lake.escribir_delta(lote1, BRONZE_PATH_EJ5, modo="overwrite")
    n0 = self.lake.contar_filas(BRONZE_PATH_EJ5)

    self.lake.merge_upsert(lote2, BRONZE_PATH_EJ5, ["Ticker", "Date"])
    n1 = self.lake.contar_filas(BRONZE_PATH_EJ5)

    self.lake.merge_upsert(lote2, BRONZE_PATH_EJ5, ["Ticker", "Date"])
    n2 = self.lake.contar_filas(BRONZE_PATH_EJ5)

    self.view.mostrar_mensaje(f"Filas: inicial={n0} | tras 1er MERGE={n1} | tras 2do MERGE={n2}")
    self.view.mostrar_dataframe(
        self.lake.leer_delta(BRONZE_PATH_EJ5).orderBy("Ticker", "Date"), num_filas=10
    )
    self.view.mostrar_mensaje(
        "El MERGE es idempotente: en la 1.ª ejecución inserta 2 filas nuevas y actualiza BBVA.MC 2026-09-02 a 10.95; en la 2.ª no duplica nada."
    )
```

#### Salida esperada
```text
Ej5
Filas: inicial=3 | tras 1er MERGE=5 | tras 2do MERGE=5
+-------+----------+-----+-------+
|Ticker |Date      |Close|Volume |
+-------+----------+-----+-------+
|BBVA.MC|2026-09-01|10.5 |1000000|
|BBVA.MC|2026-09-02|10.95|1250000|
|BBVA.MC|2026-09-03|11.1 |1100000|
|SAN.MC |2026-09-01|4.5  |2500000|
|SAN.MC |2026-09-02|4.62 |2600000|
+-------+----------+-----+-------+
```

</details>

---

### Ej6 — Schema Enforcement, `mergeSchema`, `UPDATE`, `DELETE`, Time Travel y `RESTORE`

**Nivel:** ★★ Medio · **Datos:** tabla Delta `bronze/cotizaciones_ej5` del Ej5 (5 filas)

#### Enunciado
Partiendo de la tabla del Ej5, guarda en una variable `v_base` el número de versión actual usando `history(1)` + `collect()`.
- **Ej6-a:** Añade la columna `Close_mas5 = Close + 5` e intenta hacer `append` en Delta sin opciones extra. Captura `AnalysisException` y muestra la primera línea del error.
- **Ej6-b:** Repite el `append` con `option("mergeSchema", "true")` y muestra el nuevo conteo de filas.
- **Ej6-c:** Ejecuta un `UPDATE` para poner `Volume = 0` en `Ticker = 'SAN.MC'` y luego un `DELETE` de `Ticker = 'BBVA.MC'`, mostrando el conteo antes y después del borrado.
- **Ej6-d:** Lee con `versionAsOf` la versión `v_base` y compárala con el conteo actual. Después restaura la tabla realmente a `v_base` con `restoreToVersion(v_base)`, muestra el conteo final y el `history()` completo.

<details>
<summary>Pistas</summary>

1. Importa `from pyspark.errors import AnalysisException`.
2. Para obtener la versión actual como `int`: `DeltaTable.forPath(spark, ruta).history(1).select("version").collect()[0]["version"]`.
3. Fíjate que `Ej6-a` falla y **no crea versión** en el historial (atomicidad). `RESTORE` sí crea una versión nueva (versión 6).

</details>

<details>
<summary>Solución</summary>

#### Controlador (reutilizando `DeltaLakeModel` y `StockDataModel.anadir_close_mas5`)
```python
from pyspark.errors import AnalysisException

def ejecutar_ej6(self) -> None:
    v_base = self.lake.obtener_version(BRONZE_PATH_EJ5)
    df_mas5 = self.lake.leer_delta(BRONZE_PATH_EJ5).withColumn("Close_mas5", F.col("Close") + 5)

    # Ej6-a: Schema enforcement
    print("Ej6-a")
    try:
        self.lake.escribir_delta(df_mas5, BRONZE_PATH_EJ5, modo="append")
    except AnalysisException as e:
        self.view.mostrar_error(e)

    # Ej6-b: Schema evolution
    print("Ej6-b")
    self.lake.escribir_delta(df_mas5, BRONZE_PATH_EJ5, modo="append", merge_schema=True)
    self.view.mostrar_mensaje(f"Filas tras mergeSchema append: {self.lake.contar_filas(BRONZE_PATH_EJ5)}")

    # Ej6-c: UPDATE y DELETE
    print("Ej6-c")
    self.lake.actualizar_filas(BRONZE_PATH_EJ5, "Ticker = 'SAN.MC'", {"Volume": "0"})
    antes = self.lake.contar_filas(BRONZE_PATH_EJ5)
    self.lake.borrar_filas(BRONZE_PATH_EJ5, "Ticker = 'BBVA.MC'")
    despues = self.lake.contar_filas(BRONZE_PATH_EJ5)
    self.view.mostrar_antes_despues(antes, despues)

    # Ej6-d: Time travel vs RESTORE
    print("Ej6-d")
    filas_antigua = self.lake.leer_delta(BRONZE_PATH_EJ5, version=v_base).count()
    filas_actual = self.lake.contar_filas(BRONZE_PATH_EJ5)
    self.view.mostrar_mensaje(f"Filas actual={filas_actual} | Filas versionAsOf({v_base})={filas_antigua}")
    self.lake.restaurar_version(BRONZE_PATH_EJ5, v_base)
    self.view.mostrar_mensaje(
        f"Filas tras RESTORE={self.lake.contar_filas(BRONZE_PATH_EJ5)} | Versión actual={self.lake.obtener_version(BRONZE_PATH_EJ5)}"
    )
    self.view.mostrar_dataframe(self.lake.historial(BRONZE_PATH_EJ5), num_filas=10)
```

#### Salida esperada
```text
Ej6-a
[_LEGACY_ERROR_TEMP_DELTA_0007] A schema mismatch detected when writing to the Delta table ...
Ej6-b
Filas tras mergeSchema append: 10
Ej6-c
Filas antes: 10 | Filas después: 4
Ej6-d
Filas actual=4 | Filas versionAsOf(2)=5
Filas tras RESTORE=5 | Versión actual=6
+-------+-----------------------+---------+
|version|timestamp              |operation|
+-------+-----------------------+---------+
|6      |...                    |RESTORE  |
|5      |...                    |DELETE   |
|4      |...                    |UPDATE   |
|3      |...                    |WRITE    |
|2      |...                    |MERGE    |
|1      |...                    |MERGE    |
|0      |...                    |WRITE    |
+-------+-----------------------+---------+
```

</details>

---

## Bloque C — Capa Silver: Limpieza Real, Mapeos y Unpivot (★★)

### Ej7 — Capa Silver del CSV real de sentimiento

**Nivel:** ★★ Medio · **Datos:** tabla Delta `bronze/sentimiento` del Ej4 (29 304 filas con duplicados del Ej2-c)

#### Enunciado
- **Ej7:** Lee desde la capa **Bronze** (`bronze/sentimiento`), no desde el CSV original.
  1. Cuenta cuántos valores distintos de `Sector` hay antes y después de normalizar con `initcap(trim(Sector))`.
  2. Convierte `Fecha` a `date` y `Sentimiento` a `double` (reemplazando antes `,` por `.` de forma preventiva y usando `try_cast("double")`).
  3. Elimina nulos (`dropna`) y deduplica por clave `["Fecha", "Sector"]` **después** de normalizar.
  4. Escribe el resultado en `silver/sentimiento` (Delta, `overwrite`) y muestra filas bronze vs. silver, sectores antes/después y el esquema final.

<details>
<summary>Pistas</summary>

1. En `data/raw/sentimiento_ibex.csv` hay 48 variantes de escritura de `Sector` (`'  ENERGY '`, `'energy'`, `'Energy'`…) que corresponden a 12 sectores reales.
2. Deduplica **siempre al final**: si deduplicas antes de `initcap(trim(...))`, conservarás varias filas para el mismo `(Fecha, Sector)`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/sentiment_data.py`)
```python
from pyspark.sql import DataFrame, SparkSession, functions as F


class SentimentDataModel:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def normalizar_sector(self, df: DataFrame) -> DataFrame:
        return df.withColumn("Sector", F.initcap(F.trim(F.col("Sector"))))

    def limpiar_sentimiento(self, df: DataFrame) -> DataFrame:
        return (
            self.normalizar_sector(df)
            .withColumn("Fecha", F.to_date(F.col("Fecha")))
            .withColumn(
                "Sentimiento",
                F.regexp_replace(F.trim(F.col("Sentimiento")), ",", ".").try_cast("double"),
            )
            .dropna(subset=["Fecha", "Sector", "Sentimiento"])
            .dropDuplicates(["Fecha", "Sector"])
        )
```

#### Controlador
```python
def ejecutar_ej7(self) -> None:
    df_bronze = self.lake.leer_delta(BRONZE_PATH_SENTIMIENTO)
    sec_raw = df_bronze.select("Sector").distinct().count()

    df_silver = self.sentiment_model.limpiar_sentimiento(df_bronze)
    self.lake.escribir_delta(df_silver, SILVER_PATH_SENTIMIENTO, modo="overwrite")

    sec_clean = df_silver.select("Sector").distinct().count()
    self.view.mostrar_mensaje(
        f"Bronze={df_bronze.count()} -> Silver={self.lake.contar_filas(SILVER_PATH_SENTIMIENTO)} | "
        f"Sectores: {sec_raw} -> {sec_clean}"
    )
    self.view.mostrar_esquema(df_silver)
```

#### Salida esperada
```text
Ej7
Bronze=29304 -> Silver=14652 | Sectores: 48 -> 12
root
 |-- Fecha: date (nullable = true)
 |-- Sector: string (nullable = true)
 |-- Sentimiento: double (nullable = true)
```

</details>

---

### Ej8 — Limpieza integral de un CSV «pesadilla» (comas, vacíos, ES → EN, fechas mixtas, outliers)

**Nivel:** ★★ Medio · **Datos:** CSV sintético sucio generado con el script incluido

#### Enunciado
En un examen el CSV puede venir con **todos** los defectos descritos en los enunciados: decimales con coma (`52,4`), celdas vacías o texto (`""`, `"N/A"`), sectores en español con tildes/espacios/mayúsculas (`"  energía "`, `"FINANZAS"`, `"salud"`), fechas mezcladas (`yyyy-MM-dd` y `dd/MM/yyyy`), duplicados tras normalizar y valores fuera del rango válido `[0, 100]` (`-12,5` y `145,0`).

Primero genera el fichero sucio `sentimiento_sucio.csv` (11 filas):
```python
from pathlib import Path

Path("data/raw/sentimiento_sucio.csv").write_text(
    "Fecha;Sector;Sentimiento\n"
    "2025-03-01;  energía ;52,4\n"
    "2025-03-01;ENERGIA;52.4\n"
    "02/03/2025;FINANZAS;61,8\n"
    "02/03/2025;  salud ;48.2\n"
    "2025-03-03;inmobiliario;\n"
    "2025-03-03;tecnología;N/A\n"
    "fecha_mala;industria;55,0\n"
    "03/03/2025;consumo ciclico;145,0\n"
    "03/03/2025;Energy;-12,5\n"
    "03/03/2025;  telecomunicaciones ;70,25\n"
    "2025-03-04;Financial Services;44.10\n",
    encoding="utf-8",
)
```

- **Ej8:** Implementa en `SentimentDataModel` un método `limpiar_sentimiento_avanzado(df)` que:
  1. Traduzca sectores de español a inglés estándar de Yahoo mediante `F.create_map` conservando los que ya vengan en inglés (`F.coalesce`).
  2. Parsee fechas mixtas (`yyyy-MM-dd` y `dd/MM/yyyy`) sin que Spark 4.0 lance `DateTimeException` en `"fecha_mala"`.
  3. Limpie decimales con coma y convierta con `.try_cast("double")` sin fallar en `"N/A"` ni vacíos.
  4. Elimine nulos, filtre `Sentimiento` en `[0, 100]` y deduplica por `["Fecha", "Sector"]`.
  5. Muestra el número de filas antes y después y la tabla limpia completa ordenada por `Fecha`, `Sector`.

<details>
<summary>Pistas</summary>

1. En Spark 4.0.1 el modo ANSI está activado: usa **`F.try_to_timestamp(col, F.lit("dd/MM/yyyy")).cast("date")`** dentro de `F.coalesce(...)` y **`.try_cast("double")`** en vez de `.cast("double")`.
2. Para construir el mapa desde un `dict` en PySpark: `F.create_map([F.lit(x) for x in chain(*mapa.items())])`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/sentiment_data.py`)
```python
from itertools import chain
from pyspark.sql import DataFrame, functions as F

MAPA_ES_EN = {
    "energia": "Energy",
    "energía": "Energy",
    "finanzas": "Financial Services",
    "salud": "Healthcare",
    "inmobiliario": "Real Estate",
    "tecnologia": "Technology",
    "tecnología": "Technology",
    "industria": "Industrials",
    "telecomunicaciones": "Communication Services",
    "consumo ciclico": "Consumer Cyclical",
}

def limpiar_sentimiento_avanzado(self, df: DataFrame) -> DataFrame:
    expr_mapa = F.create_map([F.lit(x) for x in chain(*MAPA_ES_EN.items())])
    clave_sec = F.lower(F.trim(F.col("Sector")))
    txt_fecha = F.trim(F.col("Fecha"))

    return (
        df
        .withColumn("Sector", F.coalesce(expr_mapa[clave_sec], F.initcap(F.trim(F.col("Sector")))))
        .withColumn(
            "Fecha",
            F.coalesce(
                F.try_to_timestamp(txt_fecha, F.lit("yyyy-MM-dd")).cast("date"),
                F.try_to_timestamp(txt_fecha, F.lit("dd/MM/yyyy")).cast("date"),
            ),
        )
        .withColumn(
            "Sentimiento",
            F.regexp_replace(F.trim(F.col("Sentimiento")), ",", ".").try_cast("double"),
        )
        .dropna(subset=["Fecha", "Sector", "Sentimiento"])
        .filter((F.col("Sentimiento") >= 0) & (F.col("Sentimiento") <= 100))
        .dropDuplicates(["Fecha", "Sector"])
        .orderBy("Fecha", "Sector")
    )
```

#### Controlador
```python
def ejecutar_ej8(self) -> None:
    df_raw = self.sentiment_model.leer_csv(SENTIMIENTO_SUCIO_CSV)
    df_clean = self.sentiment_model.limpiar_sentimiento_avanzado(df_raw)
    self.view.mostrar_antes_despues(df_raw.count(), df_clean.count())
    self.view.mostrar_dataframe(df_clean, num_filas=20)
```

#### Salida esperada
```text
Ej8
Filas antes: 11 | Filas después: 5
+----------+----------------------+-----------+
|Fecha     |Sector                |Sentimiento|
+----------+----------------------+-----------+
|2025-03-01|Energy                |52.4       |
|2025-03-02|Financial Services    |61.8       |
|2025-03-02|Healthcare            |48.2       |
|2025-03-03|Communication Services|70.25      |
|2025-03-04|Financial Services    |44.1       |
+----------+----------------------+-----------+
```
*(Se eliminaron: 1 duplicado tras mapear `energía`/`ENERGIA`, 1 vacío, 1 `"N/A"`, 1 `"fecha_mala"`, y 2 outliers `145.0` y `-12.5`.)*

</details>

---

### Ej9 — De formato ancho a largo con `unpivot` (Wide → Long)

**Nivel:** ★★ Medio · **Datos:** CSV sintético en formato ancho generado con el script incluido

#### Enunciado
Genera `precios_anchos.csv` (3 fechas × 4 empresas en columnas, con decimales con coma y un hueco vacío en `IBE.MC`):
```python
from pathlib import Path

Path("data/raw/precios_anchos.csv").write_text(
    "Fecha;BBVA.MC;SAN.MC;IBE.MC;ITX.MC\n"
    "2026-09-01;10,50;4,40;13,10;46,20\n"
    "2026-09-02;10,75;4,55;;46,80\n"
    "2026-09-03;10,60;4,50;13,25;47,10\n",
    encoding="utf-8",
)
```

- **Ej9:** Lee el CSV ancho, transfórmalo a formato largo `(Fecha, Ticker, Close)` con `.unpivot(...)`, elimina el sufijo `.MC` de `Ticker`, convierte `Fecha` a `date` y `Close` a `double` (cambiando `,` por `.`), descarta nulos y guarda en `silver/precios_largos` (Delta). Muestra las dimensiones antes/después y todas las filas resultantes.

<details>
<summary>Pistas</summary>

1. Firma exacta: `df.unpivot(ids=["Fecha"], values=None, variableColumnName="Ticker", valueColumnName="Close")`.
2. Con `values=None`, Spark despivota automáticamente todas las columnas que no están en `ids`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/stock_data.py`)
```python
def despivotar_precios_anchos(self, df_ancho: DataFrame) -> DataFrame:
    return (
        df_ancho
        .unpivot(
            ids=["Fecha"],
            values=None,
            variableColumnName="Ticker",
            valueColumnName="Close",
        )
        .withColumn("Fecha", F.to_date("Fecha"))
        .withColumn("Ticker", F.regexp_replace(F.col("Ticker"), r"\.MC$", ""))
        .withColumn("Close", F.regexp_replace(F.trim(F.col("Close")), ",", ".").try_cast("double"))
        .dropna(subset=["Fecha", "Ticker", "Close"])
        .orderBy("Fecha", "Ticker")
    )
```

#### Controlador
```python
def ejecutar_ej9(self) -> None:
    df_ancho = self.spark.read.option("header", True).option("sep", ";").csv(PRECIOS_ANCHOS_CSV)
    df_largo = self.stock_model.despivotar_precios_anchos(df_ancho)
    self.lake.escribir_delta(df_largo, SILVER_PATH_PRECIOS_LARGOS, modo="overwrite")
    self.view.mostrar_mensaje(
        f"Formato ancho: {df_ancho.count()}x{len(df_ancho.columns)} -> Formato largo: {self.lake.contar_filas(SILVER_PATH_PRECIOS_LARGOS)} filas"
    )
    self.view.mostrar_dataframe(df_largo, num_filas=20)
```

#### Salida esperada
```text
Ej9
Formato ancho: 3x5 -> Formato largo: 11 filas
+----------+------+-----+
|Fecha     |Ticker|Close|
+----------+------+-----+
|2026-09-01|BBVA  |10.5 |
|2026-09-01|IBE   |13.1 |
|2026-09-01|ITX   |46.2 |
|2026-09-01|SAN   |4.4  |
|2026-09-02|BBVA  |10.75|
|2026-09-02|ITX   |46.8 |
|2026-09-02|SAN   |4.55 |
|2026-09-03|BBVA  |10.6 |
|2026-09-03|IBE   |13.25|
|2026-09-03|ITX   |47.1 |
|2026-09-03|SAN   |4.5  |
+----------+------+-----+
```

</details>

---

## Bloque D — Capa Gold: Modelo en Estrella, Joins, Ventanas y Export (★★–★★★)

> **Nota sobre los datos de los Ej10–Ej14:** Utilizan `silver/sentimiento` (generado en el Ej7 a partir de `data/raw/sentimiento_ibex.csv`) y, en modo **solo lectura**, las tablas `hecho_cotizacion` (seleccionando sus 10 columnas base de precios) y `dim_empresa` ya generadas en `data/lake/gold/`. Escribe siempre tus salidas en una carpeta temporal de práctica para no modificar `data/lake/gold/`.

### Ej10 — Auditoría de cruces con `left_anti` (precios vs. sentimiento)

**Nivel:** ★★ Medio · **Datos:** `silver/sentimiento` (Ej7) + precios y empresas del proyecto

#### Enunciado
- **Ej10:** Implementa en `GoldDataModel` dos funciones basadas en `join(..., how="left_anti")` por `["Sector", "Date"]`:
  - **(a)** `precios_sin_sentimiento(...)`: muestra cuántas cotizaciones no tienen sentimiento.
  - **(b)** `sentimiento_sin_precios(...)`: muestra cuántas filas de sentimiento no cruzan con ningún precio y agrúpalas por `Sector` indicando `Filas`, `Desde` (`min`) y `Hasta` (`max`).
  - Imprime por consola una explicación breve de qué ocurre en ambos casos y por qué en Gold se usa `left join` y no `inner join`.

<details>
<summary>Pistas</summary>

1. Primero añade `Sector` a los precios haciendo `left join` con `dim_empresa.select("Ticker", "Sector")` por `"Ticker"`.
2. Renombra `"Fecha"` a `"Date"` en sentimiento para poder unir con `on=["Sector", "Date"]`.
3. En `(b)`, extrae primero los pares únicos `precios.select("Sector", "Date").dropDuplicates()` antes de hacer `sentimiento.join(pares, on=["Sector", "Date"], how="left_anti")`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/gold_data.py`)
```python
from pyspark.sql import DataFrame, SparkSession, functions as F


class GoldDataModel:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def anadir_sector(self, df_precios: DataFrame, df_empresa: DataFrame) -> DataFrame:
        return df_precios.join(df_empresa.select("Ticker", "Sector"), on="Ticker", how="left")

    def precios_sin_sentimiento(
        self, df_precios: DataFrame, df_empresa: DataFrame, df_sentimiento: DataFrame
    ) -> DataFrame:
        precios = self.anadir_sector(df_precios, df_empresa)
        sent = df_sentimiento.withColumnRenamed("Fecha", "Date")
        return precios.join(sent, on=["Sector", "Date"], how="left_anti")

    def sentimiento_sin_precios(
        self, df_precios: DataFrame, df_empresa: DataFrame, df_sentimiento: DataFrame
    ) -> DataFrame:
        pares = self.anadir_sector(df_precios, df_empresa).select("Sector", "Date").dropDuplicates()
        sent = df_sentimiento.withColumnRenamed("Fecha", "Date")
        return sent.join(pares, on=["Sector", "Date"], how="left_anti")

    def resumir_por_sector(self, df: DataFrame) -> DataFrame:
        return (
            df.groupBy("Sector")
            .agg(F.count("*").alias("Filas"), F.min("Date").alias("Desde"), F.max("Date").alias("Hasta"))
            .orderBy("Sector")
        )
```

#### Controlador
```python
def ejecutar_ej10(self) -> None:
    sin_sent = self.gold_model.precios_sin_sentimiento(df_precios, df_empresa, df_sentimiento)
    sin_prec = self.gold_model.sentimiento_sin_precios(df_precios, df_empresa, df_sentimiento)
    self.view.mostrar_mensaje(
        f"Precios sin sentimiento: {sin_sent.count()} | Sentimiento sin precios: {sin_prec.count()}"
    )
    self.view.mostrar_dataframe(self.gold_model.resumir_por_sector(sin_prec), num_filas=15)
    self.view.mostrar_mensaje(
        "(a) Los precios sin sentimiento corresponden a sesiones posteriores al 30-09-2026 (fin del CSV); en gold se mantienen con left join y Sentimiento=NULL sin inventar valores."
    )
    self.view.mostrar_mensaje(
        "(b) El sentimiento sin precios es el sector Crypto (sin empresas en el IBEX) y las fechas anteriores al 01-10-2024 (inicio del histórico de precios)."
    )
```

#### Salida esperada
```text
Ej10
Precios sin sentimiento: 900 | Sentimiento sin precios: 9042
+----------------------+-----+----------+----------+
|Sector                |Filas|Desde     |Hasta     |
+----------------------+-----+----------+----------+
|Basic Materials       |766  |2021-10-05|2024-09-30|
|Communication Services|766  |2021-10-05|2024-09-30|
|Consumer Cyclical     |766  |2021-10-05|2024-09-30|
|Consumer Defensive    |105  |2024-05-07|2024-09-30|
|Crypto                |1277 |2021-10-04|2026-09-30|
|Energy                |766  |2021-10-05|2024-09-30|
|Financial Services    |766  |2021-10-05|2024-09-30|
|Healthcare            |766  |2021-10-05|2024-09-30|
|Industrials           |766  |2021-10-05|2024-09-30|
|Real Estate           |766  |2021-10-05|2024-09-30|
|Technology            |766  |2021-10-05|2024-09-30|
|Utilities             |766  |2021-10-05|2024-09-30|
+----------------------+-----+----------+----------+
```

</details>

---

### Ej11 — Construcción del modelo en estrella en Gold (hecho + 3 dimensiones)

**Nivel:** ★★ Medio · **Datos:** mismos que Ej10

#### Enunciado
- **Ej11:** Construye en `GoldDataModel` las 4 tablas del modelo en estrella y guárdalas en Delta (`overwrite` + `overwriteSchema=True`) dentro de tu carpeta gold de práctica:
  1. `dim_empresa`: única por `Ticker`.
  2. `dim_sector`: sectores únicos presentes en `dim_empresa`.
  3. `dim_fecha`: fechas únicas de los precios con `Anio`, `Trimestre`, `Mes`, `Nombre_Mes`, `Dia_Semana` y `Dia_Semana_Num` (`1 = lunes ... 7 = domingo`).
  4. `hecho_cotizacion`: precios enriquecidos con `Sector` y `Sentimiento` mediante `left join`. Verifica que el conteo de filas del hecho coincide exactamente con el de los precios de entrada. Muestra los 4 conteos y las 5 primeras filas de `dim_fecha`.

<details>
<summary>Pistas</summary>

1. Para `Dia_Semana_Num`, `F.weekday("Date")` devuelve `0` para lunes y `6` para domingo: suma `+ 1` para dejar `1..7`.
2. Para el nombre del mes/día: `F.date_format("Date", "MMMM")` y `F.date_format("Date", "EEEE")`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/gold_data.py`)
```python
def construir_dim_empresa(self, df_empresa: DataFrame) -> DataFrame:
    return df_empresa.dropDuplicates(["Ticker"])

def construir_dim_sector(self, df_empresa: DataFrame) -> DataFrame:
    return df_empresa.select("Sector").dropna().dropDuplicates().orderBy("Sector")

def construir_dim_fecha(self, df_precios: DataFrame) -> DataFrame:
    return (
        df_precios.select("Date").dropna().dropDuplicates()
        .withColumn("Anio", F.year("Date"))
        .withColumn("Trimestre", F.quarter("Date"))
        .withColumn("Mes", F.month("Date"))
        .withColumn("Nombre_Mes", F.date_format("Date", "MMMM"))
        .withColumn("Dia_Semana", F.date_format("Date", "EEEE"))
        .withColumn("Dia_Semana_Num", F.weekday("Date") + 1)
        .orderBy("Date")
    )

def construir_hecho(
    self, df_precios: DataFrame, df_empresa: DataFrame, df_sentimiento: DataFrame
) -> DataFrame:
    sent = df_sentimiento.withColumnRenamed("Fecha", "Date")
    return self.anadir_sector(df_precios, df_empresa).join(sent, on=["Sector", "Date"], how="left")
```

#### Controlador
```python
def ejecutar_ej11(self) -> None:
    hecho = self.gold_model.construir_hecho(df_precios, df_empresa, df_sentimiento)
    dim_empresa = self.gold_model.construir_dim_empresa(df_empresa)
    dim_sector = self.gold_model.construir_dim_sector(df_empresa)
    dim_fecha = self.gold_model.construir_dim_fecha(df_precios)

    assert hecho.count() == df_precios.count(), "El join ha alterado el número de cotizaciones"

    self.lake.escribir_delta(hecho, GOLD_HECHO, modo="overwrite", overwrite_schema=True)
    self.lake.escribir_delta(dim_empresa, GOLD_DIM_EMPRESA, modo="overwrite", overwrite_schema=True)
    self.lake.escribir_delta(dim_sector, GOLD_DIM_SECTOR, modo="overwrite", overwrite_schema=True)
    self.lake.escribir_delta(dim_fecha, GOLD_DIM_FECHA, modo="overwrite", overwrite_schema=True)

    self.view.mostrar_mensaje(
        f"hecho={hecho.count()} | dim_empresa={dim_empresa.count()} | "
        f"dim_sector={dim_sector.count()} | dim_fecha={dim_fecha.count()}"
    )
    self.view.mostrar_dataframe(dim_fecha, num_filas=5)
```

#### Salida esperada
```text
Ej11
hecho=19260 | dim_empresa=36 | dim_sector=11 | dim_fecha=535
+----------+----+---------+---+----------+----------+--------------+
|Date      |Anio|Trimestre|Mes|Nombre_Mes|Dia_Semana|Dia_Semana_Num|
+----------+----+---------+---+----------+----------+--------------+
|2024-10-01|2024|4        |10 |October   |Tuesday   |2             |
|2024-10-02|2024|4        |10 |October   |Wednesday |3             |
|2024-10-03|2024|4        |10 |October   |Thursday  |4             |
|2024-10-04|2024|4        |10 |October   |Friday    |5             |
|2024-10-07|2024|4        |10 |October   |Monday    |1             |
+----------+----+---------+---+----------+----------+--------------+
only showing top 5 rows
```

</details>

---

### Ej12 — Funciones ventana: `lag`, media móvil y ranking diario

**Nivel:** ★★ Medio · **Datos:** `gold/hecho_cotizacion` del Ej11

#### Enunciado
- **Ej12:** Implementa `anadir_metricas(df)` en `GoldDataModel` para calcular sobre `hecho_cotizacion`:
  1. `Rango_Dia_Pct = (High - Low) / Open * 100`.
  2. `Variacion_Intradia_Pct = (Close - Open) / Open * 100`.
  3. `Retorno_Diario_Pct = (Adj_Close / lag(Adj_Close) - 1) * 100` particionado por `Ticker` y ordenado por `Date`.
  4. `Media_Movil_5d`: media móvil de `Close` de las últimas 5 sesiones por empresa (`rowsBetween(-4, 0)`).
  5. `Rank_Dia`: posición de la empresa ese día ordenada de mayor a menor `Retorno_Diario_Pct` usando `dense_rank()`.

  Guarda la tabla actualizada en Delta con `overwrite` + `mergeSchema=True`. Comprueba cuántas filas tienen `Retorno_Diario_Pct` nulo (debe ser 36, el primer día de cada empresa) y muestra la empresa líder (`Rank_Dia == 1`) de las 5 sesiones más recientes.

<details>
<summary>Pistas</summary>

1. Define dos ventanas separadas: `w_emp = Window.partitionBy("Ticker").orderBy("Date")` y `w_dia = Window.partitionBy("Date").orderBy(F.desc("Retorno_Diario_Pct"))`.
2. Para la media móvil de 5 días usa `w_emp.rowsBetween(-4, 0)`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/gold_data.py`)
```python
from pyspark.sql import DataFrame, Window, functions as F

def anadir_metricas(self, df: DataFrame) -> DataFrame:
    w_emp = Window.partitionBy("Ticker").orderBy("Date")
    w_5d = w_emp.rowsBetween(-4, 0)
    w_dia = Window.partitionBy("Date").orderBy(F.desc("Retorno_Diario_Pct"))

    return (
        df
        .withColumn("Rango_Dia_Pct", (F.col("High") - F.col("Low")) / F.col("Open") * 100)
        .withColumn("Variacion_Intradia_Pct", (F.col("Close") - F.col("Open")) / F.col("Open") * 100)
        .withColumn(
            "Retorno_Diario_Pct",
            (F.col("Adj_Close") / F.lag("Adj_Close", 1).over(w_emp) - 1) * 100,
        )
        .withColumn("Media_Movil_5d", F.avg("Close").over(w_5d))
        .withColumn("Rank_Dia", F.dense_rank().over(w_dia))
    )
```

#### Controlador
```python
def ejecutar_ej12(self) -> None:
    hecho = self.gold_model.anadir_metricas(self.lake.leer_delta(GOLD_HECHO))
    self.lake.escribir_delta(hecho, GOLD_HECHO, modo="overwrite", merge_schema=True)
    nulos_ret = hecho.filter(F.col("Retorno_Diario_Pct").isNull()).count()
    self.view.mostrar_mensaje(f"Columnas={len(hecho.columns)} | Nulos en Retorno_Diario_Pct={nulos_ret}")
    lideres = (
        hecho.filter(F.col("Rank_Dia") == 1)
        .select("Date", "Ticker", "Close", "Retorno_Diario_Pct", "Media_Movil_5d")
        .orderBy(F.desc("Date"))
    )
    self.view.mostrar_dataframe(lideres, num_filas=5)
```

#### Salida esperada
```text
Ej12
Columnas=17 | Nulos en Retorno_Diario_Pct=36
+----------+-------+------------------+------------------+------------------+
|Date      |Ticker |Close             |Retorno_Diario_Pct|Media_Movil_5d    |
+----------+-------+------------------+------------------+------------------+
|2026-11-04|CABK.MC|11.899999618530273|6.38678599646294  |11.417999839782714|
|2026-11-03|GRF.MC |11.229999542236328|2.090904929421167 |10.91599998474121 |
|2026-11-02|FDR.MC |19.56999969482422 |4.652400515453303 |18.891999816894533|
|2026-10-30|REP.MC |30.729999542236328|4.4882682817843245|29.322000122070314|
|2026-10-29|FER.MC |50.81999969482422 |3.7990209255160057|47.613999938964845|
+----------+-------+------------------+------------------+------------------+
only showing top 5 rows
```

</details>

---

### Ej13 — Variación acumulada, cuartiles (`approxQuantile`) y cambios > 8 %

**Nivel:** ★★★ Difícil · **Datos:** `gold/hecho_cotizacion` del Ej12

#### Enunciado
Adapta los clásicos análisis de la Práctica 0 a una tabla en formato largo dentro de `GoldDataModel`:
- **Ej13-a:** Calcula para cada `Ticker` su variación acumulada en todo el periodo `((Close_Fin - Close_Ini) / Close_Ini) * 100` (obteniendo primer y último día de cada empresa con `row_number()`) y clasifícala en `Bajada Fuerte` (`<= -15 %`), `Bajada` (`< -1 %`), `Neutra` (`[-1 %, 1 %]`), `Subida` (`< 15 %`) y `Subida Fuerte` (`>= 15 %`). Muestra el top 5 con mayor subida.
- **Ej13-b:** Para `BBVA.MC`, calcula sus cuartiles `Q1`, `Q2`, `Q3` sobre `Close` con `approxQuantile("Close", [0.25, 0.5, 0.75], 0.01)`, asigna una columna `Cuartil` (`Q1..Q4`) a cada sesión y muestra los umbrales y cuántas sesiones caen en cada cuartil.
- **Ej13-c:** Cuenta cuántas sesiones en todo el IBEX han tenido una variación diaria absoluta `|Retorno_Diario_Pct| > 8 %`.

<details>
<summary>Pistas</summary>

1. Para primer y último cierre por empresa: `w_asc = Window.partitionBy("Ticker").orderBy("Date")` y `w_desc = Window.partitionBy("Ticker").orderBy(F.desc("Date"))`, filtrando `row_number() == 1` en ambos y haciendo `join(..., on="Ticker")`.
2. `approxQuantile` devuelve una lista de `float` en Python: `q1, q2, q3 = df_bbva.approxQuantile("Close", [0.25, 0.5, 0.75], 0.01)`.

</details>

<details>
<summary>Solución</summary>

#### Modelo (`src/models/gold_data.py`)
```python
def variacion_acumulada_por_empresa(self, df: DataFrame) -> DataFrame:
    w_asc = Window.partitionBy("Ticker").orderBy("Date")
    w_desc = Window.partitionBy("Ticker").orderBy(F.desc("Date"))

    ini = (
        df.withColumn("rn", F.row_number().over(w_asc))
        .filter("rn = 1")
        .select("Ticker", F.col("Close").alias("Close_Ini"))
    )
    fin = (
        df.withColumn("rn", F.row_number().over(w_desc))
        .filter("rn = 1")
        .select("Ticker", F.col("Close").alias("Close_Fin"))
    )
    return (
        ini.join(fin, on="Ticker", how="inner")
        .withColumn("Variacion_Pct", ((F.col("Close_Fin") - F.col("Close_Ini")) / F.col("Close_Ini")) * 100)
        .withColumn(
            "Categoria",
            F.when(F.col("Variacion_Pct") <= -15, "Bajada Fuerte")
             .when(F.col("Variacion_Pct") < -1, "Bajada")
             .when(F.col("Variacion_Pct") <= 1, "Neutra")
             .when(F.col("Variacion_Pct") < 15, "Subida")
             .otherwise("Subida Fuerte"),
        )
        .orderBy(F.desc("Variacion_Pct"))
    )

def asignar_cuartiles_ticker(self, df: DataFrame, ticker: str) -> tuple[DataFrame, list[float]]:
    df_t = df.filter(F.col("Ticker") == ticker)
    q1, q2, q3 = df_t.approxQuantile("Close", [0.25, 0.5, 0.75], 0.01)
    df_q = df_t.withColumn(
        "Cuartil",
        F.when(F.col("Close") <= q1, "Q1")
         .when(F.col("Close") <= q2, "Q2")
         .when(F.col("Close") <= q3, "Q3")
         .otherwise("Q4"),
    )
    return df_q, [q1, q2, q3]
```

#### Controlador
```python
def ejecutar_ej13(self) -> None:
    hecho = self.lake.leer_delta(GOLD_HECHO)

    print("Ej13-a")
    self.view.mostrar_dataframe(self.gold_model.variacion_acumulada_por_empresa(hecho), num_filas=5)

    print("Ej13-b")
    df_q, (q1, q2, q3) = self.gold_model.asignar_cuartiles_ticker(hecho, "BBVA.MC")
    self.view.mostrar_mensaje(f"BBVA.MC cuartiles: Q1={q1:.2f}, Q2={q2:.2f}, Q3={q3:.2f}")
    self.view.mostrar_dataframe(df_q.groupBy("Cuartil").count().orderBy("Cuartil"), num_filas=4)

    print("Ej13-c")
    n_extremos = hecho.filter(F.abs(F.col("Retorno_Diario_Pct")) > 8).count()
    self.view.mostrar_mensaje(f"Sesiones con |Retorno_Diario_Pct| > 8%: {n_extremos}")
```

#### Salida esperada
```text
Ej13-a
+-------+------------------+------------------+------------------+-------------+
|Ticker |Close_Ini         |Close_Fin         |Variacion_Pct     |Categoria    |
+-------+------------------+------------------+------------------+-------------+
|IDR.MC |16.479999542236328|59.880001068115234|263.3495311371201 |Subida Fuerte|
|UNI.MC |1.0720000267028809|3.309999942779541 |208.76864368744572|Subida Fuerte|
|REP.MC |11.9399995803833  |29.75             |149.16248781848748|Subida Fuerte|
|SAN.MC |4.375999927520752 |10.729999542236328|145.20109049260134|Subida Fuerte|
|BBVA.MC|9.300000190734863 |22.440000534057617|141.29032337454677|Subida Fuerte|
+-------+------------------+------------------+------------------+-------------+
Ej13-b
BBVA.MC cuartiles: Q1=12.73, Q2=16.47, Q3=20.07
+-------+-----+
|Cuartil|count|
+-------+-----+
|Q1     |133  |
|Q2     |133  |
|Q3     |133  |
|Q4     |136  |
+-------+-----+
Ej13-c
Sesiones con |Retorno_Diario_Pct| > 8%: 66
```

</details>

---

### Ej14 — `OPTIMIZE` y exportación a Parquet con `coalesce(1)` para Power BI

**Nivel:** ★★★ Difícil · **Datos:** las 4 tablas Delta de Gold del Ej11–Ej12

#### Enunciado
- **Ej14:** Compacta cada una de las 4 tablas Delta de Gold (`hecho_cotizacion`, `dim_empresa`, `dim_sector`, `dim_fecha`) usando `optimize().executeCompaction()`, y expórtalas en carpetas Parquet independientes dentro de `export/gold/<tabla>` con `coalesce(1)`.
  Verifica por código que:
  1. En cada carpeta exportada existe **exactamente 1 fichero `.parquet`**.
  2. No se ha copiado ninguna carpeta `_delta_log`.
  3. El conteo de filas leído de vuelta desde Parquet coincide con el de Gold.

<details>
<summary>Pistas</summary>

1. Reutiliza `DeltaLakeModel.optimizar(ruta)` y `DeltaLakeModel.exportar_parquet(df, destino)`.
2. Comprueba los ficheros con `[f for f in os.listdir(destino) if f.endswith(".parquet")]`.

</details>

<details>
<summary>Solución</summary>

#### Controlador
```python
import os
from pathlib import Path

def ejecutar_ej14(self) -> None:
    tablas = {
        "hecho_cotizacion": (GOLD_HECHO, EXPORT_HECHO),
        "dim_empresa": (GOLD_DIM_EMPRESA, EXPORT_DIM_EMPRESA),
        "dim_sector": (GOLD_DIM_SECTOR, EXPORT_DIM_SECTOR),
        "dim_fecha": (GOLD_DIM_FECHA, EXPORT_DIM_FECHA),
    }
    for nombre, (origen, destino) in tablas.items():
        self.lake.optimizar(origen)
        self.lake.exportar_parquet(self.lake.leer_delta(origen), destino)

        parquets = [f for f in os.listdir(destino) if f.endswith(".parquet")]
        sin_log = not (Path(destino) / "_delta_log").exists()
        filas = self.lake.leer_parquet(destino).count()
        assert len(parquets) == 1 and sin_log
        self.view.mostrar_mensaje(
            f"{nombre}: {filas} filas exportadas | {len(parquets)} fichero .parquet | sin _delta_log={sin_log}"
        )
```

#### Salida esperada
```text
Ej14
hecho_cotizacion: 19260 filas exportadas | 1 fichero .parquet | sin _delta_log=True
dim_empresa: 36 filas exportadas | 1 fichero .parquet | sin _delta_log=True
dim_sector: 11 filas exportadas | 1 fichero .parquet | sin _delta_log=True
dim_fecha: 535 filas exportadas | 1 fichero .parquet | sin _delta_log=True
```

</details>

---

### Ej15 — Simulacro integrador de examen (de CSV sucio a Gold exportado)

**Nivel:** ★★★ Difícil · **Tiempo objetivo:** 45 minutos · **Datos:** 100 % autónomo (script generador incluido)

#### Enunciado
Este ejercicio simula de principio a fin el **Bloque 1 del examen real** en un escenario autocontenido. Primero ejecuta este script generador en tu carpeta de pruebas para crear las 3 fuentes (`activos.json`, `precios_lote1.csv`, `precios_lote2.csv` y `sentimiento_sim.csv`):

```python
import json
from pathlib import Path

raw = Path("data/simulacro/raw")
raw.mkdir(parents=True, exist_ok=True)

(raw / "activos.json").write_text(json.dumps([
    {"ticker": "BBVA.MC", "nombre": "BBVA", "sector": "Financial Services"},
    {"ticker": "IBE.MC", "nombre": "Iberdrola", "sector": "Utilities"},
    {"ticker": "ITX.MC", "nombre": "Inditex", "sector": "Consumer Cyclical"},
]), encoding="utf-8")

(raw / "precios_lote1.csv").write_text(
    "Fecha;Ticker;Open;High;Low;Close;Volume\n"
    "2026-01-02;BBVA.MC;10,00;10,40;9,90;10,20;5000000\n"
    "2026-01-03;BBVA.MC;10,25;10,60;10,10;10,50;5200000\n"
    "2026-01-02;IBE.MC;12,00;12,30;11,90;12,10;3000000\n"
    "2026-01-03;IBE.MC;12,15;12,40;12,05;12,35;3100000\n"
    "2026-01-02;ITX.MC;45,00;46,00;44,80;45,50;1500000\n"
    "2026-01-03;ITX.MC;45,60;46,20;45,20;45,90;1600000\n",
    encoding="utf-8",
)

(raw / "precios_lote2.csv").write_text(
    "Fecha;Ticker;Open;High;Low;Close;Volume\n"
    "2026-01-03;BBVA.MC;10,25;10,60;10,10;10,55;5250000\n"
    "2026-01-04;BBVA.MC;10,55;10,90;10,40;10,80;5400000\n"
    "2026-01-04;IBE.MC;12,35;12,50;12,20;12,45;2900000\n"
    "2026-01-04;ITX.MC;46,00;46,80;45,80;46,50;1700000\n",
    encoding="utf-8",
)

(raw / "sentimiento_sim.csv").write_text(
    "Fecha;Sector;Sentimiento\n"
    "2026-01-02;  finanzas ;58,5\n"
    "02/01/2026;FINANZAS;58.5\n"
    "2026-01-03;finanzas;62,0\n"
    "2026-01-02;utilities;49,0\n"
    "03/01/2026;Utilities;51,5\n"
    "2026-01-02;consumo ciclico;70,0\n"
    "2026-01-03;consumo ciclico;\n"
    "2026-01-02;crypto;80,0\n",
    encoding="utf-8",
)
```

Resuelve todos los apartados en arquitectura MVC estricta (`# Ej15-a`..`# Ej15-f`):
- **Ej15-a (Bronze + MERGE):** Ingiere `precios_lote1.csv` a `bronze/precios` (Delta), aplica `merge_upsert` con `precios_lote2.csv` por `["Fecha", "Ticker"]` **dos veces** (comprueba idempotencia: 9 filas y `BBVA.MC` `2026-01-03` corregido a `10,55`). Ingiere también `sentimiento_sim.csv` y `activos.json` (`multiLine=True`) a sus carpetas de bronze en Delta.
- **Ej15-b (Silver):** Limpia desde bronze las 3 tablas:
  - `silver/precios`: `Fecha`→`Date` (`date`), decimales con coma a `double`, `Volume` a `long`, sin nulos ni duplicados por `(Ticker, Date)`.
  - `silver/sentimiento`: traduce `finanzas`→`Financial Services`, `utilities`→`Utilities`, `consumo ciclico`→`Consumer Cyclical`, parsea fechas mixtas (`yyyy-MM-dd` y `dd/MM/yyyy`), decimales con coma (`try_cast`), rango `[0, 100]`, sin nulos ni duplicados por `(Fecha, Sector)` (deben quedar **6 filas**).
  - `silver/activos`: renombra a `Ticker`, `Nombre`, `Sector` y deduplica por `Ticker`.
- **Ej15-c (Auditoría `left_anti`):** Muestra cuántas cotizaciones quedan sin sentimiento (**4**) y cuántas filas de sentimiento quedan sin cotizaciones (**1**, `Crypto`).
- **Ej15-d (Gold estrella):** Construye y guarda en Delta `hecho_cotizacion` (9 filas, `left join`), `dim_empresa` (3), `dim_sector` (3) y `dim_fecha` (3).
- **Ej15-e (Ventanas):** Añade al hecho `Retorno_Diario_Pct` (`lag`) y `Media_Movil_2d` (`rowsBetween(-1, 0)`) por `Ticker` ordenado por `Date`, y actualiza Gold con `mergeSchema=True`. Muestra la tabla final ordenada por `Ticker`, `Date`.
- **Ej15-f (Export):** Exporta las 4 tablas de Gold a `export/gold/<tabla>` en Parquet con `coalesce(1)` y muestra los conteos exportados.

<details>
<summary>Pistas</summary>

1. Reutiliza exactamente las mismas clases `DeltaLakeModel`, `SentimentDataModel`, `StockDataModel`, `GoldDataModel` y `ConsoleView` que ya has montado en los ejercicios anteriores.
2. Verifica cada capa con `assert` o conteos antes de pasar a la siguiente: Bronze precios = `9`, Silver sentimiento = `6`, Anti-joins = `4` y `1`, Gold hecho = `9`.

</details>

<details>
<summary>Solución</summary>

#### Modelos (métodos clave específicos del simulacro)
```python
# En StockDataModel
def limpiar_precios_csv(self, df: DataFrame) -> DataFrame:
    df = df.withColumn("Date", F.to_date("Fecha")).drop("Fecha")
    for col_num in ("Open", "High", "Low", "Close"):
        df = df.withColumn(col_num, F.regexp_replace(F.trim(F.col(col_num)), ",", ".").try_cast("double"))
    return (
        df.withColumn("Volume", F.col("Volume").try_cast("long"))
        .dropna(subset=["Date", "Ticker", "Close"])
        .dropDuplicates(["Ticker", "Date"])
    )

# En GoldDataModel
def anadir_ventanas_simulacro(self, df: DataFrame) -> DataFrame:
    w = Window.partitionBy("Ticker").orderBy("Date")
    return (
        df
        .withColumn("Retorno_Diario_Pct", (F.col("Close") / F.lag("Close", 1).over(w) - 1) * 100)
        .withColumn("Media_Movil_2d", F.avg("Close").over(w.rowsBetween(-1, 0)))
    )
```

#### Controlador (`SimulacroController`)
```python
class SimulacroController:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.lake = DeltaLakeModel(spark)
        self.stock = StockDataModel(spark)
        self.sentiment = SentimentDataModel(spark)
        self.gold = GoldDataModel(spark)
        self.view = ConsoleView()

    def ejecutar_ej15a(self) -> None:
        df_p1 = self.spark.read.option("header", True).option("sep", ";").csv(SIM_PRECIOS_LOTE1)
        df_p2 = self.spark.read.option("header", True).option("sep", ";").csv(SIM_PRECIOS_LOTE2)
        self.lake.escribir_delta(df_p1, SIM_BRONZE_PRECIOS, modo="overwrite")
        self.lake.merge_upsert(df_p2, SIM_BRONZE_PRECIOS, ["Fecha", "Ticker"])
        self.lake.merge_upsert(df_p2, SIM_BRONZE_PRECIOS, ["Fecha", "Ticker"])

        df_s = self.sentiment.leer_csv(SIM_SENTIMIENTO_CSV)
        self.lake.escribir_delta(df_s, SIM_BRONZE_SENT, modo="overwrite")

        df_a = self.spark.read.option("multiLine", True).json(SIM_ACTIVOS_JSON)
        self.lake.escribir_delta(df_a, SIM_BRONZE_ACTIVOS, modo="overwrite")
        self.view.mostrar_mensaje(f"Bronze precios tras 2 MERGE: {self.lake.contar_filas(SIM_BRONZE_PRECIOS)} filas")

    def ejecutar_ej15b(self) -> None:
        df_p = self.stock.limpiar_precios_csv(self.lake.leer_delta(SIM_BRONZE_PRECIOS))
        self.lake.escribir_delta(df_p, SIM_SILVER_PRECIOS, modo="overwrite")

        df_s = self.sentiment.limpiar_sentimiento_avanzado(self.lake.leer_delta(SIM_BRONZE_SENT))
        self.lake.escribir_delta(df_s, SIM_SILVER_SENT, modo="overwrite")

        df_a = (
            self.lake.leer_delta(SIM_BRONZE_ACTIVOS)
            .withColumnRenamed("ticker", "Ticker")
            .withColumnRenamed("nombre", "Nombre")
            .withColumnRenamed("sector", "Sector")
            .dropDuplicates(["Ticker"])
        )
        self.lake.escribir_delta(df_a, SIM_SILVER_ACTIVOS, modo="overwrite")
        self.view.mostrar_mensaje(
            f"Silver -> precios={self.lake.contar_filas(SIM_SILVER_PRECIOS)}, "
            f"sentimiento={self.lake.contar_filas(SIM_SILVER_SENT)}, activos={self.lake.contar_filas(SIM_SILVER_ACTIVOS)}"
        )

    def ejecutar_ej15c(self) -> None:
        df_p = self.lake.leer_delta(SIM_SILVER_PRECIOS)
        df_a = self.lake.leer_delta(SIM_SILVER_ACTIVOS)
        df_s = self.lake.leer_delta(SIM_SILVER_SENT)
        anti_p = self.gold.precios_sin_sentimiento(df_p, df_a, df_s).count()
        anti_s = self.gold.sentimiento_sin_precios(df_p, df_a, df_s).count()
        self.view.mostrar_mensaje(f"Precios sin sentimiento={anti_p} | Sentimiento sin precios={anti_s}")

    def ejecutar_ej15d(self) -> None:
        df_p = self.lake.leer_delta(SIM_SILVER_PRECIOS)
        df_a = self.lake.leer_delta(SIM_SILVER_ACTIVOS)
        df_s = self.lake.leer_delta(SIM_SILVER_SENT)

        self.lake.escribir_delta(self.gold.construir_hecho(df_p, df_a, df_s), SIM_GOLD_HECHO, overwrite_schema=True)
        self.lake.escribir_delta(self.gold.construir_dim_empresa(df_a), SIM_GOLD_DIM_EMP, overwrite_schema=True)
        self.lake.escribir_delta(self.gold.construir_dim_sector(df_a), SIM_GOLD_DIM_SEC, overwrite_schema=True)
        self.lake.escribir_delta(self.gold.construir_dim_fecha(df_p), SIM_GOLD_DIM_FEC, overwrite_schema=True)
        self.view.mostrar_mensaje(f"Gold hecho={self.lake.contar_filas(SIM_GOLD_HECHO)} filas")

    def ejecutar_ej15e(self) -> None:
        hecho = self.gold.anadir_ventanas_simulacro(self.lake.leer_delta(SIM_GOLD_HECHO))
        self.lake.escribir_delta(hecho, SIM_GOLD_HECHO, modo="overwrite", merge_schema=True)
        self.view.mostrar_dataframe(
            hecho.select("Date", "Ticker", "Sector", "Close", "Sentimiento", "Retorno_Diario_Pct", "Media_Movil_2d")
            .orderBy("Ticker", "Date"),
            num_filas=20,
        )

    def ejecutar_ej15f(self) -> None:
        for nombre, origen, destino in [
            ("hecho_cotizacion", SIM_GOLD_HECHO, SIM_EXP_HECHO),
            ("dim_empresa", SIM_GOLD_DIM_EMP, SIM_EXP_DIM_EMP),
            ("dim_sector", SIM_GOLD_DIM_SEC, SIM_EXP_DIM_SEC),
            ("dim_fecha", SIM_GOLD_DIM_FEC, SIM_EXP_DIM_FEC),
        ]:
            self.lake.exportar_parquet(self.lake.leer_delta(origen), destino)
            self.view.mostrar_mensaje(f"Exportado {nombre}: {self.lake.leer_parquet(destino).count()} filas")
```

#### Salida esperada (Ej15-a .. Ej15-f)
```text
Ej15-a
Bronze precios tras 2 MERGE: 9 filas
Ej15-b
Silver -> precios=9, sentimiento=6, activos=3
Ej15-c
Precios sin sentimiento=4 | Sentimiento sin precios=1
Ej15-d
Gold hecho=9 filas
Ej15-e
+----------+-------+------------------+-----+-----------+------------------+------------------+
|Date      |Ticker |Sector            |Close|Sentimiento|Retorno_Diario_Pct|Media_Movil_2d    |
+----------+-------+------------------+-----+-----------+------------------+------------------+
|2026-01-02|BBVA.MC|Financial Services|10.2 |58.5       |NULL              |10.2              |
|2026-01-03|BBVA.MC|Financial Services|10.55|62.0       |3.431372549019618 |10.375            |
|2026-01-04|BBVA.MC|Financial Services|10.8 |NULL       |2.369668246445489 |10.675            |
|2026-01-02|IBE.MC |Utilities         |12.1 |49.0       |NULL              |12.1              |
|2026-01-03|IBE.MC |Utilities         |12.35|51.5       |2.066115702479343 |12.225            |
|2026-01-04|IBE.MC |Utilities         |12.45|NULL       |0.809716599190291 |12.399999999999999|
|2026-01-02|ITX.MC |Consumer Cyclical |45.5 |70.0       |NULL              |45.5              |
|2026-01-03|ITX.MC |Consumer Cyclical |45.9 |NULL       |0.879120879120876 |45.7              |
|2026-01-04|ITX.MC |Consumer Cyclical |46.5 |NULL       |1.3071895424836555|46.2              |
+----------+-------+------------------+-----+-----------+------------------+------------------+
Ej15-f
Exportado hecho_cotizacion: 9 filas
Exportado dim_empresa: 3 filas
Exportado dim_sector: 3 filas
Exportado dim_fecha: 3 filas
```

</details>
