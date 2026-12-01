# Bloque 1 — Arquitectura MVC con PySpark y Delta Lake

> **Ámbito de esta guía:** Preparación del **Bloque 1 del examen práctico de MDAT** (Spark `4.0.1` + Delta Lake `4.0.1` en modo local con Python `3.11`). El día del examen dispondrás de VS Code (con la extensión *Spark & Hive Tools*) y una chuleta con los nombres de las funciones principales: el objetivo aquí no es memorizar firmas, sino **estructurar rápido el proyecto en MVC, encadenar bien las capas bronze → silver → gold y no atascarte en errores típicos**.

---

## Índice

1. [Arquitectura MVC aplicada a PySpark](#1-arquitectura-mvc-aplicada-a-pyspark)
   - [Responsabilidad de cada capa](#11-responsabilidad-de-cada-capa)
   - [Árbol de carpetas recomendado](#12-árbol-de-carpetas-recomendado)
   - [Flujo de ejecución de un ejercicio](#13-flujo-de-ejecución-de-un-ejercicio)
   - [Normas del profesor (cumplimiento estricto)](#14-normas-del-profesor-cumplimiento-estricto)
   - [Plantilla mínima copiable (arranque en 10 minutos)](#15-plantilla-mínima-copiable-arranque-en-10-minutos)
   - [Trabajar con VS Code y «Spark & Hive Tools»](#16-trabajar-con-vs-code-y-spark--hive-tools)
2. [SparkSession con Delta Lake 4.0.1](#2-sparksession-con-delta-lake-401)
   - [Cada opción explicada](#21-cada-opción-explicada)
   - [Evaluación perezosa, `explain()` y shuffles](#22-evaluación-perezosa-explain-y-shuffles)
   - [Errores típicos de entorno (Windows / Linux)](#23-errores-típicos-de-entorno-windows--linux)
3. [Lectura y escritura de datos (CSV, JSON, Parquet, Delta)](#3-lectura-y-escritura-de-datos-csv-json-parquet-delta)
   - [CSV y definición explícita de esquemas (`StructType`)](#31-csv-y-definición-explícita-de-esquemas-structtype)
   - [JSON (`multiLine`)](#32-json-multiline)
   - [Parquet: estructura interna, modos y particionado](#33-parquet-estructura-interna-modos-y-particionado)
   - [Delta Lake: lectura, escritura y `convertToDelta`](#34-delta-lake-lectura-escritura-y-converttodelta)
   - [De `pandas`/`yfinance` a Spark y apilado con `unionByName`](#35-de-pandasyfinance-a-spark-y-apilado-con-unionbyname)
4. [Limpieza de datos (capa Silver)](#4-limpieza-de-datos-capa-silver)
   - [Filosofía de la arquitectura Medallion](#41-filosofía-de-la-arquitectura-medallion)
   - [Spark 4.0 y el modo ANSI: cuidado con `cast` y `to_date`](#42-spark-40-y-el-modo-ansi-cuidado-con-cast-y-to_date)
   - [Recetario de limpieza en estilo MVC](#43-recetario-de-limpieza-en-estilo-mvc)
   - [Validación sistemática con conteos](#44-validación-sistemática-con-conteos)
5. [Operaciones transaccionales en Delta Lake](#5-operaciones-transaccionales-en-delta-lake)
   - [Transaction log (`_delta_log`) y garantías ACID](#51-transaction-log-_delta_log-y-garantías-acid)
   - [`MERGE` idempotente (insert y upsert)](#52-merge-idempotente-insert-y-upsert)
   - [`DELETE` y `UPDATE`](#53-delete-y-update)
   - [Schema enforcement vs. `mergeSchema` vs. `overwriteSchema`](#54-schema-enforcement-vs-mergeschema-vs-overwriteschema)
   - [`history()`, time travel (`versionAsOf`) y `restoreToVersion()`](#55-history-time-travel-versionasof-y-restoretoversion)
   - [Mantenimiento: `OPTIMIZE` y `VACUUM`](#56-mantenimiento-optimize-y-vacuum)
6. [Capa Gold: modelo en estrella, joins, ventanas y exportación](#6-capa-gold-modelo-en-estrella-joins-ventanas-y-exportación)
   - [Hechos frente a dimensiones](#61-hechos-frente-a-dimensiones)
   - [Construcción del modelo en estrella (`GoldDataModel`)](#62-construcción-del-modelo-en-estrella-golddatamodel)
   - [Joins y auditoría con `left_anti`](#63-joins-y-auditoría-con-left_anti)
   - [Funciones ventana: `lag`, medias móviles y `rank`](#64-funciones-ventana-lag-medias-móviles-y-rank)
   - [Exportación a Parquet para Power BI (`coalesce(1)`)](#65-exportación-a-parquet-para-power-bi-coalesce1)
7. [Receta del examen: de CSV sucio a gold en estrella en 45 minutos](#7-receta-del-examen-de-csv-sucio-a-gold-en-estrella-en-45-minutos)
8. [Errores frecuentes y cómo salir de ellos](#8-errores-frecuentes-y-cómo-salir-de-ellos)

---

## 1. Arquitectura MVC aplicada a PySpark

En un examen o práctica de ingeniería de datos es tentador escribir un único script lineal de 300 líneas con `# Ej1`, `# Ej2`, `# Ej3`… **No lo hagas.** El profesor penaliza mezclar lógica, configuración y salidas en un solo archivo, porque el patrón **Modelo–Vista–Controlador (MVC)** es requisito explícito de la asignatura.

La idea central del MVC en PySpark es muy sencilla: **cada operación de datos se escribe una sola vez como función reutilizable en un modelo**, y cada ejercicio del controlador se limita a encadenar llamadas a modelos y pedir a la vista que imprima exactamente lo solicitado.

### 1.1. Responsabilidad de cada capa

| Capa / Módulo | Qué **SÍ** hace | Qué **NO** debe hacer nunca |
| :--- | :--- | :--- |
| **`src/config/spark_session.py`** | Crea y configura la `SparkSession` (Delta, `PYSPARK_PYTHON`, `setLogLevel`). | Leer datos, ejecutar consultas o imprimir resultados de ejercicios. |
| **`src/config/paths.py`** | Centraliza **todas** las rutas relativas a partir de `PROJECT_ROOT` usando `pathlib.Path`. | Hardcodear rutas absolutas (`C:\Users\...` o `/home/...`). |
| **`src/models/*.py`** | Contiene toda la lógica de negocio y de Spark: leer fuentes, limpiar, transformar, hacer `MERGE`, construir dimensiones/hechos, calcular ventanas. Devuelve `DataFrame`, `int`, `dict`… | Llamar a `print()` o `.show()`. El modelo **devuelve** datos; no los imprime. |
| **`src/views/console_view.py`** | Recibe `DataFrame` o valores ya calculados y los presenta por consola (`show()`, `printSchema()`, `print(...)` de textos y reflexiones). | Transformar DataFrames, leer archivos del disco o contener lógica de Spark compleja. |
| **`src/controllers/practice_controller.py`** | Orquesta los ejercicios (`ejecutar_ej1a()`, `ejecutar_ej2()`…). Instancia los modelos y la vista, decide el orden de pasos y pasa resultados a la vista. | Implementar pipelines largos de `withColumn` o `merge` directamente dentro del controlador. |
| **`main.py`** | Punto de entrada mínimo: crea `spark`, crea el `controller`, etiqueta cada ejercicio (`# Ej1-a` + `print("Ej1-a")`), llama al método correspondiente y ejecuta `spark.stop()`. | Contener lógica de datos, rutas o `DataFrame` sueltos. |

> **Truco:** Si dudas dónde poner una función, hazte dos preguntas:
> 1. *¿Transforma, lee o escribe datos?* → **`src/models/`**.
> 2. *¿Imprime por pantalla?* → **`src/views/`**.
> 3. *¿Coordina el paso 1, luego el 2 y luego muestra el resultado?* → **`src/controllers/`**.

---

### 1.2. Árbol de carpetas recomendado

Esta estructura está probada con el proyecto real de la asignatura y escala desde la Práctica 0 hasta el bloque de ML:

```text
mi_proyecto_examen/
├── main.py                              # Punto de entrada: etiquetas # EjX + llamadas al controller
├── data/
│   ├── raw/                             # Ficheros de entrada originales (CSV, JSON) — solo lectura
│   │   ├── sentimiento_ibex.csv
│   │   └── companies.json
│   ├── lake/                            # Data Lake en formato Delta (se regenera con el código)
│   │   ├── bronze/                      # Datos crudos fieles al origen (una carpeta por fuente)
│   │   │   ├── ibex/
│   │   │   └── sentimiento/
│   │   ├── silver/                      # Datos limpios, tipados y deduplicados
│   │   │   ├── ibex/
│   │   │   ├── empresa/
│   │   │   └── sentimiento/
│   │   └── gold/                        # Modelo en estrella (hecho + dimensiones)
│   │       ├── hecho_cotizacion/
│   │       ├── dim_empresa/
│   │       ├── dim_sector/
│   │       └── dim_fecha/
│   └── export/
│       └── gold/                        # Parquet plano (coalesce(1)) listo para Power BI
│           ├── hecho_cotizacion/
│           ├── dim_empresa/
│           ├── dim_sector/
│           └── dim_fecha/
└── src/
    ├── __init__.py
    ├── config/
    │   ├── __init__.py
    │   ├── paths.py                     # Rutas relativas centralizadas con pathlib
    │   └── spark_session.py             # get_spark_session() con Delta Lake
    ├── models/
    │   ├── __init__.py
    │   ├── delta_lake.py                # Operaciones genéricas Parquet/Delta (reutilizable 100 %)
    │   ├── sentiment_data.py            # Ingesta y limpieza de la fuente 1 (CSV)
    │   ├── stock_data.py                # Ingesta y limpieza de la fuente 2 (precios/empresas)
    │   └── gold_data.py                 # Modelo en estrella, anti-joins y métricas ventana
    ├── views/
    │   ├── __init__.py
    │   └── console_view.py              # Todos los show(), printSchema() y print()
    └── controllers/
        ├── __init__.py
        └── practice_controller.py       # Un método ejecutar_ejX() por apartado del examen
```

> **Cuidado:** Recuerda crear los archivos `__init__.py` vacíos en `src/`, `src/config/`, `src/models/`, `src/views/` y `src/controllers/` para evitar problemas de importación al ejecutar desde distintos terminales o configuraciones de VS Code.

---

### 1.3. Flujo de ejecución de un ejercicio

```text
main.py
  │  spark = get_spark_session()                 ◄── src/config/spark_session.py
  │  controller = PracticeController(spark)
  │
  │  # Ej8
  │  print("Ej8")
  └──► controller.ejecutar_ej8()                 ◄── src/controllers/practice_controller.py
         │
         ├──► lake.leer_delta(BRONZE_PATH_...)   ◄── src/models/delta_lake.py + paths.py
         ├──► model.limpiar_sentimiento(df)      ◄── src/models/sentiment_data.py
         ├──► lake.escribir_delta(df, SILVER...) ◄── src/models/delta_lake.py
         └──► view.mostrar_filas_bronze_silver() ◄── src/views/console_view.py
```

Fíjate en la ventaja práctica en un examen: `DeltaLakeModel` es **genérico** y sirve para todas las tablas (bronze, silver, gold, export). Lo escribes una vez en el minuto 5 y no vuelves a escribir `DeltaTable.forPath(...)` ni `spark.read.format("delta")...` el resto del examen.

---

### 1.4. Normas del profesor (cumplimiento estricto)

Las normas oficiales de entrega de la asignatura establecen criterios eliminatorios. Conviene interiorizarlos para cumplirlos de forma automática:

1. **Rutas relativas siempre:** prohibidas las rutas absolutas. Usa `Path(__file__).resolve().parents[2]` en `src/config/paths.py` y `.as_posix()` para pasar rutas a Spark sin problemas de barras invertidas en Windows.
2. **Módulo aparte para `SparkSession`:** nunca inicialices `SparkSession.builder` dentro de `main.py` ni de un modelo. Siempre en `src/config/spark_session.py`.
3. **Etiquetado obligatorio de cada ejercicio:** comentario exacto `# Ej1-a` seguido de `print("Ej1-a")` justo antes de ejecutarlo:
   ```python
   # Ej1-a
   print("Ej1-a")
   controller.ejecutar_ej1a()
   ```
4. **Salidas limpias por consola:** imprime **únicamente** lo que pide el enunciado («muestra el esquema y 5 filas», «muestra cuántas filas se han eliminado»). Elimina cualquier `print("debug...")` o `df.show()` intermedio antes de entregar.
5. **Reflexiones y justificaciones por consola:** si un apartado pide comentar, reflexionar o justificar, imprímelo desde un método de `ConsoleView`:
   ```python
   # Ej2-b
   print("Ej2-b")
   print("Comentario/Reflexión: ...")
   ```
6. **Archivos `.py`:** todo el código fuente debe entregarse en ficheros `.py` dentro de un `.zip` ejecutable en cualquier máquina (incluyendo los ficheros `.csv`/`.json` necesarios).

---

### 1.5. Plantilla mínima copiable (arranque en 10 minutos)

Esta es la base mínima completa que puedes replicar al empezar el examen y adaptar cambiando solo los nombres de las tablas y columnas del enunciado.

#### 1) `src/config/paths.py`

```python
"""Rutas del proyecto centralizadas con pathlib (siempre relativas a la raíz)."""
from pathlib import Path

# Raíz del proyecto: src/config/paths.py -> parents[2] es la carpeta raíz
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
LAKE_DIR = DATA_DIR / "lake"
EXPORT_DIR = DATA_DIR / "export" / "gold"

# Fuentes crudas (.as_posix() evita problemas con '\' en Spark sobre Windows)
SENTIMIENTO_CSV_PATH = (RAW_DIR / "sentimiento_ibex.csv").as_posix()
COMPANIES_JSON_PATH = (RAW_DIR / "companies.json").as_posix()

# Capa Bronze
BRONZE_PATH_PRECIOS = (LAKE_DIR / "bronze" / "precios").as_posix()
BRONZE_PATH_SENTIMIENTO = (LAKE_DIR / "bronze" / "sentimiento").as_posix()

# Capa Silver
SILVER_PATH_PRECIOS = (LAKE_DIR / "silver" / "precios").as_posix()
SILVER_PATH_EMPRESA = (LAKE_DIR / "silver" / "empresa").as_posix()
SILVER_PATH_SENTIMIENTO = (LAKE_DIR / "silver" / "sentimiento").as_posix()

# Capa Gold (modelo en estrella)
GOLD_PATH_HECHO = (LAKE_DIR / "gold" / "hecho_cotizacion").as_posix()
GOLD_PATH_DIM_EMPRESA = (LAKE_DIR / "gold" / "dim_empresa").as_posix()
GOLD_PATH_DIM_SECTOR = (LAKE_DIR / "gold" / "dim_sector").as_posix()
GOLD_PATH_DIM_FECHA = (LAKE_DIR / "gold" / "dim_fecha").as_posix()

# Export Parquet para Power BI
EXPORT_PATH_HECHO = (EXPORT_DIR / "hecho_cotizacion").as_posix()
EXPORT_PATH_DIM_EMPRESA = (EXPORT_DIR / "dim_empresa").as_posix()
EXPORT_PATH_DIM_SECTOR = (EXPORT_DIR / "dim_sector").as_posix()
EXPORT_PATH_DIM_FECHA = (EXPORT_DIR / "dim_fecha").as_posix()
```

#### 2) `src/config/spark_session.py`

```python
"""Módulo dedicado a inicializar la SparkSession con soporte para Delta Lake."""
import os
import sys
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def get_spark_session(app_name: str = "ExamenMDAT") -> SparkSession:
    """Crea o reutiliza una SparkSession local configurada para Delta Lake 4.x."""
    # Garantiza que driver y workers usen exactamente el Python del entorno activo
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Detección de Java 17 del entorno Conda (Windows y Linux) si JAVA_HOME no está fijado
    if "JAVA_HOME" not in os.environ:
        for candidato in (
            os.path.join(sys.prefix, "Library"),       # Windows (conda-forge openjdk)
            os.path.join(sys.prefix, "lib", "jvm"),    # Linux (conda-forge openjdk)
        ):
            if os.path.exists(os.path.join(candidato, "bin")):
                os.environ["JAVA_HOME"] = candidato
                break

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
```

#### 3) `src/models/delta_lake.py`

```python
"""Modelo genérico para operaciones de lectura, escritura y gestión en Parquet y Delta."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


class DeltaLakeModel:
    """Encapsula todas las operaciones del data lake, reutilizables para cualquier tabla."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    # --- Parquet ---

    def leer_parquet(self, ruta: str) -> DataFrame:
        return self.spark.read.parquet(ruta)

    def escribir_parquet(
        self,
        df: DataFrame,
        ruta: str,
        modo: str = "overwrite",
        partition_by: list[str] | None = None,
    ) -> None:
        escritor = df.write.mode(modo)
        if partition_by:
            escritor = escritor.partitionBy(*partition_by)
        escritor.parquet(ruta)

    def exportar_parquet(self, df: DataFrame, ruta: str) -> None:
        """Exporta a un único fichero .parquet por carpeta (ideal para Power BI)."""
        self.escribir_parquet(df.coalesce(1), ruta, modo="overwrite")

    # --- Delta ---

    def convertir_a_delta(self, ruta: str) -> None:
        """Convierte una carpeta Parquet existente en tabla Delta sin reescribir datos."""
        DeltaTable.convertToDelta(self.spark, f"parquet.`{ruta}`")

    def leer_delta(self, ruta: str, version: int | None = None) -> DataFrame:
        lector = self.spark.read.format("delta")
        if version is not None:
            lector = lector.option("versionAsOf", version)
        return lector.load(ruta)

    def escribir_delta(
        self,
        df: DataFrame,
        ruta: str,
        modo: str = "overwrite",
        merge_schema: bool = False,
        overwrite_schema: bool = False,
        partition_by: list[str] | None = None,
    ) -> None:
        escritor = df.write.format("delta").mode(modo)
        if merge_schema:
            escritor = escritor.option("mergeSchema", "true")
        elif overwrite_schema:
            escritor = escritor.option("overwriteSchema", "true")
        if partition_by:
            escritor = escritor.partitionBy(*partition_by)
        escritor.save(ruta)

    def contar_filas(self, ruta: str) -> int:
        return self.leer_delta(ruta).count()

    def merge_insertar_nuevos(
        self, nuevos: DataFrame, ruta: str, claves: list[str]
    ) -> None:
        """Inserta solo claves inexistentes (carga incremental idempotente)."""
        condicion = " AND ".join(f"d.{c} = n.{c}" for c in claves)
        destino = DeltaTable.forPath(self.spark, ruta)
        (
            destino.alias("d")
            .merge(nuevos.alias("n"), condicion)
            .whenNotMatchedInsertAll()
            .execute()
        )

    def merge_upsert(
        self, nuevos: DataFrame, ruta: str, claves: list[str]
    ) -> None:
        """Actualiza filas existentes e inserta las nuevas por clave (upsert idempotente)."""
        condicion = " AND ".join(f"d.{c} = n.{c}" for c in claves)
        destino = DeltaTable.forPath(self.spark, ruta)
        (
            destino.alias("d")
            .merge(nuevos.alias("n"), condicion)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def actualizar_filas(self, ruta: str, condicion: str, valores: dict[str, str]) -> None:
        DeltaTable.forPath(self.spark, ruta).update(condition=condicion, set=valores)

    def borrar_filas(self, ruta: str, condicion: str) -> None:
        DeltaTable.forPath(self.spark, ruta).delete(condicion)

    def obtener_version(self, ruta: str) -> int:
        return (
            DeltaTable.forPath(self.spark, ruta)
            .history(1)
            .select("version")
            .collect()[0]["version"]
        )

    def historial(self, ruta: str) -> DataFrame:
        return (
            DeltaTable.forPath(self.spark, ruta)
            .history()
            .select("version", "timestamp", "operation")
        )

    def restaurar_version(self, ruta: str, version: int) -> None:
        DeltaTable.forPath(self.spark, ruta).restoreToVersion(version)

    def optimizar(self, ruta: str) -> None:
        DeltaTable.forPath(self.spark, ruta).optimize().executeCompaction()
```

#### 4) `src/views/console_view.py`

```python
"""Vista: únicamente imprime resultados, esquemas y reflexiones por consola."""
from pyspark.sql import DataFrame


class ConsoleView:
    @staticmethod
    def mostrar_dataframe(df: DataFrame, num_filas: int = 5, truncar: bool = False) -> None:
        if df is not None:
            df.show(num_filas, truncate=truncar)

    @staticmethod
    def mostrar_esquema(df: DataFrame) -> None:
        if df is not None:
            df.printSchema()

    @staticmethod
    def mostrar_mensaje(texto: str) -> None:
        print(texto)

    @staticmethod
    def mostrar_antes_despues(antes: int, despues: int) -> None:
        print(f"Filas antes: {antes} | Filas después: {despues}")

    @staticmethod
    def mostrar_error(e: Exception) -> None:
        print(str(e).splitlines()[0])
```

#### 5) `src/controllers/practice_controller.py` y `main.py`

```python
# src/controllers/practice_controller.py
from pyspark.sql import SparkSession
from src.models.delta_lake import DeltaLakeModel
from src.views.console_view import ConsoleView


class PracticeController:
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.lake = DeltaLakeModel(spark)
        self.view = ConsoleView()

    def ejecutar_ej1(self) -> None:
        self.view.mostrar_mensaje(f"Spark operativo: v{self.spark.version}")
```

```python
# main.py
from src.config.spark_session import get_spark_session
from src.controllers.practice_controller import PracticeController


def main() -> None:
    spark = get_spark_session()
    controller = PracticeController(spark)

    # Ej1
    print("Ej1")
    controller.ejecutar_ej1()

    spark.stop()


if __name__ == "__main__":
    main()
```

---

### 1.6. Trabajar con VS Code y «Spark & Hive Tools»

En el aula de examen tendrás **VS Code** con la extensión **Spark & Hive Tools** instalada. Conviene seguir un flujo disciplinado para no perder tiempo ni romper el patrón MVC:

1. **Selecciona primero el intérprete de Python correcto:** haz clic en la esquina inferior derecha de VS Code (selector de intérprete) y elige el entorno Conda de la asignatura (p. ej., `aplicacion2026`). Si ves subrayados amarillos en `import pyspark` o `import delta`, es señal de que estás en otro intérprete.
2. **Ejecución del proyecto completo:** lanza siempre `python main.py` desde el terminal integrado de VS Code situado en la **raíz del proyecto**. Así garantizas que los imports `from src...` funcionan igual que cuando el profesor corrija tu `.zip`.
3. **Pruebas rápidas interactivas:** si la extensión *Spark & Hive Tools* o la ventana interactiva de VS Code te permite ejecutar bloques seleccionados (o celdas `# %%`) sobre PySpark local, úsala **solo como banco de pruebas** para inspeccionar un CSV o afinar una expresión regular. En cuanto funcione, **pasa el código limpio a su método del modelo** y bórralo del bloque temporal.
4. **Cuidado con re-ejecutar `main.py`:** al tener ejercicios destructivos (`convertToDelta`, `append`, `DELETE`) conviene ir comentando los ya verificados o diseñar los pasos con `mode("overwrite")` / `MERGE` idempotente, tal como se hace en el `main.py` de la práctica.

> **Cuidado:** Aunque ejecutes código en modo interactivo con *Spark & Hive Tools*, **nunca entregues un notebook ni un script suelto** con celdas sin MVC. Al final del examen ejecuta `python main.py` de principio a fin desde un terminal limpio para confirmar que no hay errores de importación ni variables fantasma en memoria.

---

## 2. SparkSession con Delta Lake 4.0.1

### 2.1. Cada opción explicada

```python
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (
    SparkSession.builder
    .appName("IBEX35")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
```

| Línea | Función | ¿Obligatoria para Delta? |
| :--- | :--- | :--- |
| `.appName("IBEX35")` | Nombre de la aplicación en logs y Spark UI (`localhost:4040`). | Recomendada. |
| `.master("local[*]")` | Modo local usando todos los núcleos de CPU disponibles (sin clúster). | Recomendada (en examen siempre local). |
| `.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")` | Activa el parser y optimizador de Delta (`MERGE`, `DELETE`, `UPDATE`, `RESTORE`, `OPTIMIZE`). | **Sí.** Sin ella fallan las operaciones Delta. |
| `.config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")` | Sustituye el catálogo por defecto de Spark por el catálogo Delta. | **Sí.** |
| `configure_spark_with_delta_pip(builder)` | Inyecta automáticamente los `.jar` de `delta-spark` instalados vía `pip`. | **Sí.** Sin ella verás `ClassNotFoundException: io.delta.sql.DeltaSparkSessionExtension`. |
| `.getOrCreate()` | Crea la sesión o devuelve la ya activa en el proceso. | **Sí.** |
| `spark.sparkContext.setLogLevel("ERROR")` | Oculta los `INFO`/`WARN` verbosos de Spark para que la consola cumpla la norma de salidas limpias. | Muy recomendada en examen. |

> **Truco:** Al terminar `main.py`, llama siempre a `spark.stop()` para liberar los recursos de la JVM limpiamente.

---

### 2.2. Evaluación perezosa, `explain()` y shuffles

Aunque el examen es práctico, entender tres ideas te ahorra muchos errores de rendimiento y depuración:

- **Transformaciones (perezosas):** `select`, `filter`, `withColumn`, `join`, `groupBy`, `dropDuplicates`, `unpivot` **no ejecutan nada** al escribirse; solo construyen el plan lógico (DAG). Por eso un error de ruta suele salir al leer, pero un error de conversión (`CAST_INVALID_INPUT`) **salta solo cuando ejecutas una acción**.
- **Acciones (disparan ejecución):** `show()`, `count()`, `collect()`, `head()`, `tail()`, `write...save()`.
- **`df.explain()`:** imprime el plan físico que Spark ejecutará. Si ves `Exchange`, hay un **shuffle** (movimiento de datos entre particiones; ocurre en `groupBy`, `join`, `dropDuplicates`, `orderBy`, `Window.partitionBy`). Filtrar filas y seleccionar columnas *antes* de agrupar o cruzar reduce el coste del shuffle.

---

### 2.3. Errores típicos de entorno (Windows / Linux)

| Síntoma / Error | Causa | Solución rápida |
| :--- | :--- | :--- |
| `Python worker exited unexpectedly (crashed)` o `WinError 10038` | Spark lanza los workers con otro `python.exe` distinto al del entorno Conda. | Fijar antes de crear la sesión:<br>`os.environ["PYSPARK_PYTHON"] = sys.executable`<br>`os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable` |
| `UnsupportedOperationException: getSubject is not supported` o `JAVA_GATEWAY_EXITED` | Se está usando Java 21/24 del sistema en lugar de **Java 17** (requisito de Spark 4.0.1 + Hadoop 3.4). | Apuntar `JAVA_HOME` al OpenJDK 17 del entorno Conda (`sys.prefix/Library` en Windows o `sys.prefix/lib/jvm` en Linux). |
| `HADOOP_HOME and hadoop.home.dir are unset` o fallo al escribir Parquet/Delta en Windows | Faltan `winutils.exe` y `hadoop.dll` para Hadoop 3.4.0 en Windows. | Colocar ambos en `C:\hadoop\bin`, definir `HADOOP_HOME=C:\hadoop` y añadir `%HADOOP_HOME%\bin` al `PATH`. |
| Mensaje `ERROR ShutdownHookManager: Exception while deleting Spark temp dir` al cerrar en Windows | Windows bloquea archivos temporales mientras la JVM intenta borrarlos al hacer `spark.stop()`. | No corrompe datos. Se silencia en `spark_session.py` bajando el log de `ShutdownHookManager` a `OFF` (o se ignora). |

---

## 3. Lectura y escritura de datos (CSV, JSON, Parquet, Delta)

### 3.1. CSV y definición explícita de esquemas (`StructType`)

Un fichero CSV es **texto plano**: no almacena tipos de datos. Al leerlo sin opciones de esquema, todas las columnas llegan como `string`.

```python
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, DateType, LongType


class IngestaModel:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def leer_csv_crudo(self, ruta: str, sep: str = ";") -> DataFrame:
        """Lectura ideal para capa Bronze: todo como string, sin perder filas por errores de tipo."""
        return (
            self.spark.read
            .option("header", True)      # 1.ª fila = nombres de columna
            .option("sep", sep)          # ';' muy frecuente en CSV europeos
            .option("encoding", "UTF-8") # Evita corrupción de tildes y 'ñ'
            .csv(ruta)
        )

    def leer_csv_con_infer(self, ruta: str, sep: str = ";") -> DataFrame:
        """Inferencia automática: cómoda para exploración rápida, pero realiza una pasada extra."""
        return (
            self.spark.read
            .option("header", True)
            .option("sep", sep)
            .option("inferSchema", True)
            .option("dateFormat", "dd/MM/yyyy")
            .csv(ruta)
        )

    def leer_csv_con_esquema(self, ruta: str, sep: str = ";") -> DataFrame:
        """Esquema explícito: más rápido, control exacto de nombres, tipos y nulabilidad."""
        esquema = StructType([
            StructField("Fecha", DateType(), False),
            StructField("Ticker", StringType(), False),
            StructField("Close", DoubleType(), False),
            StructField("Volume", LongType(), True),
        ])
        return (
            self.spark.read
            .option("header", True)
            .option("sep", sep)
            .option("dateFormat", "yyyy-MM-dd")
            .schema(esquema)
            .csv(ruta)
        )
```

> **Cuidado con `header=True` + `schema(...)`:**
> - Con `header=False`, Spark trata la primera fila como datos y asigna nombres `_c0`, `_c1`… (si pasas `schema`, usa los nombres del `StructType`).
> - Si el CSV tiene **decimales con coma** (`"52,4"`) o celdas sucias (`"N/A"`), **NO uses `inferSchema=True` ni `DoubleType()` al leer en Bronze**: léelo como `string`, guárdalo tal cual en Bronze y límpialo en Silver.
> - Si una columna se llama con un punto (p. ej. `BBVA.MC` o `K.P`), Spark interpreta el punto como acceso a un `struct`. Para referenciarla debes escapar el nombre con **backticks**: `F.col("`BBVA.MC`")`.

#### Tipos más frecuentes de `pyspark.sql.types`

| Tipo en PySpark | Equivalente habitual | Ejemplo |
| :--- | :--- | :--- |
| `StringType()` | Texto (`str`) | `"BBVA.MC"`, `"Energy"` |
| `IntegerType()` / `LongType()` | Entero 32 / 64 bits (`int`) | `2026`, `1758889` (`Volume`, `MarketCap`) |
| `DoubleType()` | Decimal coma flotante (`float`) | `25.68`, `51.94` |
| `DecimalType(10, 2)` | Decimal exacto (precios/importes) | `1234.56` |
| `DateType()` | Fecha sin hora (`YYYY-MM-DD`) | `2026-09-15` |
| `TimestampType()` | Fecha y hora | `2026-09-15 09:00:00` |
| `BooleanType()` | Booleano (`True`/`False`) | `True` |

---

### 3.2. JSON (`multiLine`)

Spark asume por defecto formato **JSON Lines** (un objeto JSON completo por línea). Sin embargo, archivos como `data/raw/companies.json` contienen un **array JSON formateado en varias líneas**:

```json
[
  { "ticker": "IBE.MC", "name": "Iberdrola" },
  { "ticker": "REP.MC", "name": "Repsol" }
]
```

Para leer ese tipo de JSON con Spark **es imprescindible `.option("multiLine", True)`**:

```python
def leer_json_multilinea(self, ruta: str) -> DataFrame:
    """Lee un fichero JSON con estructura multilínea (p. ej. array de objetos)."""
    return self.spark.read.option("multiLine", True).json(ruta)
```

> **Cuidado:** Si olvidas `.option("multiLine", True)` al leer un array JSON formateado, Spark devuelve una única columna `_corrupt_record` llena de errores y ninguna de tus columnas reales.

---

### 3.3. Parquet: estructura interna, modos y particionado

**Parquet** es un formato binario **columnar** (almacena contiguos los valores de cada columna) con compresión **Snappy** por defecto. Su diseño interno explica las dos optimizaciones clave que pregunta el profesor:

| Pieza interna de Parquet | Qué contiene | Optimización que habilita |
| :--- | :--- | :--- |
| **Row group** (~128 MB) | Corte horizontal de filas; su *footer* guarda estadísticas `min`/`max` por columna. | **Predicate pushdown:** al hacer `.filter("Close > 100")`, Spark se salta row groups enteros cuyo `max <= 100` sin leerlos. |
| **Column chunk** | Todos los valores de **una** columna dentro de un row group, almacenados contiguos. | **Column pruning:** al hacer `.select("Ticker", "Date", "Close")`, Spark lee solo esos 3 column chunks e ignora el resto de columnas. |
| **Compresión Snappy** | Compresión rápida sobre cada bloque de columna. | Menor tamaño en disco y menor I/O priorizando velocidad de lectura. |

#### Modos de escritura y `partitionBy`

```python
# Sobrescribe la carpeta si ya existe (el más usado al reconstruir capas)
df.write.mode("overwrite").parquet(ruta)

# Añade ficheros nuevos SIN comprobar duplicados (Parquet es inmutable)
df.write.mode("append").parquet(ruta)

# Otros modos: "ignore" (no hace nada si existe) y "error" / "errorifexists" (por defecto)

# Particionado físico en subcarpetas: ruta/Sector=Energy/part-0000...parquet
df.write.mode("overwrite").partitionBy("Sector").parquet(ruta)
```

> **Cuidado con `partitionBy`:** particiona solo por columnas de **cardinalidad baja o media** (ej. `Anio`, `Sector`) por las que se filtre con frecuencia. Particionar por una columna con miles de valores distintos (ej. `Fecha` diaria con pocos datos o un `ID` único) genera miles de ficheros diminutos (*small files problem*) y hunde el rendimiento.
>
> **Cuidado con `append` en Parquet:** Parquet es inmutable; hacer `append` simplemente suelta nuevos ficheros `.parquet` en la carpeta. Si ejecutas dos veces la misma carga en `append`, **duplicas todas las filas** (14 652 → 29 304). Tampoco permite `UPDATE` ni `DELETE` por fila. Ese es exactamente el problema que resuelve **Delta Lake**.

---

### 3.4. Delta Lake: lectura, escritura y `convertToDelta`

Una tabla Delta **son ficheros Parquet normales más una carpeta `_delta_log/`** que registra cada transacción en ficheros JSON (`00000000000000000000.json`, `00000000000000000001.json`…).

```python
from delta.tables import DeltaTable

# 1. Escribir directamente en formato Delta
df.write.format("delta").mode("overwrite").save(ruta)

# 2. Leer una tabla Delta
df = spark.read.format("delta").load(ruta)

# 3. Convertir una carpeta Parquet existente en Delta SIN reescribir los datos
DeltaTable.convertToDelta(spark, f"parquet.`{ruta}`")
```

> **Cuidado con `convertToDelta`:**
> 1. La ruta debe ir rodeada de **backticks** (`` ` ``), NO comillas simples ni dobles: `"parquet.`data/lake/bronze/ibex`"` (en Python: `f"parquet.`{ruta}`"`).
> 2. En el enunciado de la Práctica 1 aparecía una errata (`parquet.Restore\`...\``): el formato correcto es estrictamente `parquet.\`ruta\``.
> 3. Si la carpeta **ya es una tabla Delta**, `convertToDelta` es seguro (no duplica datos), pero si intentas escribir **Parquet puro** encima de una carpeta que ya tiene `_delta_log`, corromperás la tabla. Cuando una carpeta pasa a Delta, léela y escríbela siempre con `.format("delta")`.

---

### 3.5. De `pandas`/`yfinance` a Spark y apilado con `unionByName`

Cuando ingieres datos desde `yfinance` (o desde un DataFrame de `pandas`), recuerda tres detalles que causan errores constantes:

1. **Índice → columna con `reset_index()`:** `yfinance` devuelve la fecha como índice de `pandas`, y Spark **no tiene índices** (se perdería la fecha). Haz siempre `pdf.reset_index(inplace=True)` y convierte a fecha pura (`pdf["Date"] = pdf["Date"].dt.date`).
2. **Espacios en nombres de columna:** `Stock Splits` y `Adj Close` tienen espacios que Delta rechaza. Normalízalos antes de crear el DataFrame de Spark: `pdf.columns = [str(c).replace(" ", "_") for c in pdf.columns]`.
3. **Apilar DataFrames con `unionByName` en lugar de `union`:** `df1.union(df2)` apila **por posición** (si el orden de columnas cambia, mezcla datos sin avisar). `df1.unionByName(df2)` apila **por nombre** y admite `allowMissingColumns=True` si algún lote trae una columna extra.

```python
# Ejemplo MVC: apilar varios DataFrames con seguridad
df_total = df_lote_1.unionByName(df_lote_2)
```

---

## 4. Limpieza de datos (capa Silver)

### 4.1. Filosofía de la arquitectura Medallion

| Capa | Propósito | Qué contiene | Regla de oro |
| :--- | :--- | :--- | :--- |
| **Bronze** | Copia fiel del origen (crudo). | Cada fuente en su carpeta, sin transformar (CSV todo `string`, JSON/API sin filtrar). | Permite reprocesar Silver sin volver a descargar ni leer el CSV original. |
| **Silver** | Dato limpio, tipado y validado. | Misma granularidad que la fuente, pero con tipos correctos (`date`, `double`), texto normalizado, sin nulos críticos ni duplicados por clave. | **Siempre lee desde Bronze** y escribe en Silver (`overwrite` o `MERGE`). |
| **Gold** | Dato modelado para negocio / Power BI / ML. | Fuentes cruzadas en **modelo en estrella** (hecho + dimensiones) + columnas calculadas (retornos, medias móviles). | **Siempre lee desde Silver.** Se organiza por las preguntas a responder, no por el origen. |

> **Truco:** Bronze, Silver y Gold son una organización **lógica** por calidad. Técnicamente las tres son tablas Delta normales: todas admiten `MERGE`, `DELETE`, `history()` y time travel.

---

### 4.2. Spark 4.0 y el modo ANSI: cuidado con `cast` y `to_date`

> **¡MUY IMPORTANTE EN SPARK 4.0.1!**
> A partir de Spark 4.0, el modo ANSI (`spark.sql.ansi.enabled = true`) viene **activado por defecto**. Eso cambia un comportamiento clásico de Spark 3.x:
> - Con texto sucio (`"N/A"`, `"abc"`, `""`) o fechas con formato distinto (`"15/02/2025"` cuando pides `"yyyy-MM-dd"`):
>   - `F.col("x").cast("double")` **LANZA EXCEPCIÓN** (`NumberFormatException: [CAST_INVALID_INPUT]`) en lugar de devolver `NULL`.
>   - `F.to_date("Fecha", "yyyy-MM-dd")` **LANZA EXCEPCIÓN** (`DateTimeException: [CANNOT_PARSE_TIMESTAMP]`) en lugar de devolver `NULL`.
> - **Solución nativa en Spark 4.0.1 (sin tocar la configuración global):**
>   - Para números: usa **`.try_cast("double")`** (o `.try_cast("int")`, `.try_cast("date")`). Devuelve `NULL` si el valor es malformado y luego lo limpias con `dropna()`.
>   - Para fechas con formato o formatos mixtos: usa **`F.try_to_timestamp(col, formato).cast("date")`** (nota: `F.try_to_date` **no** existe en PySpark 4.0.1; la función correcta es `F.try_to_timestamp`).
> - Si los datos ya están limpios (como el `sentimiento_ibex.csv` real tras normalizar), `cast("double")` y `F.to_date(...)` funcionan igual, pero usar `try_cast` y `try_to_timestamp` hace que tu código de examen **no explote jamás** si el profesor cuela un `"N/A"` o una fecha rota.

---

### 4.3. Recetario de limpieza en estilo MVC

A continuación tienes todas las transformaciones típicas de Silver agrupadas como métodos reutilizables de un modelo (`SilverCleanerModel`).

#### A. Decimales con coma → punto y conversión a `double`

El `regexp_replace` **siempre va antes del cast**, porque opera sobre texto:

```python
from pyspark.sql import DataFrame, functions as F

def limpiar_decimal(df: DataFrame, columna: str) -> DataFrame:
    """Convierte '52,4' o ' 52.4 ' a double; valores corruptos ('N/A', '') pasan a NULL."""
    limpia = F.regexp_replace(F.trim(F.col(columna)), ",", ".")
    return df.withColumn(columna, limpia.try_cast("double"))
```

#### B. Conversión de fechas (un formato o varios formatos mezclados)

```python
def limpiar_fecha_mixta(df: DataFrame, columna: str) -> DataFrame:
    """Admite fechas en ISO ('yyyy-MM-dd'), europeo ('dd/MM/yyyy') y con guiones ('dd-MM-yyyy')."""
    txt = F.trim(F.col(columna))
    fecha = F.coalesce(
        F.try_to_timestamp(txt, F.lit("yyyy-MM-dd")).cast("date"),
        F.try_to_timestamp(txt, F.lit("dd/MM/yyyy")).cast("date"),
        F.try_to_timestamp(txt, F.lit("dd-MM-yyyy")).cast("date"),
    )
    return df.withColumn(columna, fecha)
```

> **Truco:** Si el CSV trae un único formato limpio (ej. `2025-10-05`), basta con `F.to_date(F.col("Fecha"))` o `F.to_date(F.col("Fecha"), "dd/MM/yyyy")`. Si mezcla varios formatos o trae celdas vacías, usa `F.coalesce` con `F.try_to_timestamp(..., F.lit(fmt)).cast("date")` (recuerda que el segundo parámetro de `try_to_timestamp` es una columna o `F.lit(...)`, o pásalo como cadena según versión — en Spark 4.0.1 `F.try_to_timestamp(col, F.lit("dd/MM/yyyy"))` funciona siempre sin ambigüedad).

#### C. Normalización de cadenas de texto (`trim`, `lower`, `upper`, `initcap`, sufijos)

```python
def normalizar_texto(df: DataFrame, columna: str) -> DataFrame:
    """Quita espacios extremos, colapsa espacios internos y unifica capitalización."""
    # '  financial   services ' -> 'Financial Services'
    limpio = F.regexp_replace(F.trim(F.col(columna)), r"\s+", " ")
    return df.withColumn(columna, F.initcap(limpio))

def quitar_sufijo_mc(df: DataFrame, columna: str = "Ticker") -> DataFrame:
    """Quita el sufijo '.MC' del final del ticker ('BBVA.MC' -> 'BBVA')."""
    return df.withColumn(columna, F.regexp_replace(F.col(columna), r"\.MC$", ""))
```

> **Cuidado:** En expresiones regulares, el punto `.` significa "cualquier carácter". Para buscar un punto literal (como `.MC`), escápalo siempre con barra invertida en una *raw string*: `r"\.MC$"`.

#### D. Mapeo de valores (p. ej. sectores en español → inglés)

En el examen es muy común traducir o homogenizar categorías. Tienes **tres formas limpias**; elige la que mejor encaje según el número de categorías:

1. **Diccionario + `F.create_map` (recomendada cuando hay 5–30 categorías):**
   ```python
   from itertools import chain

   MAPA_SECTORES_ES_EN = {
       "finanzas": "Financial Services",
       "servicios financieros": "Financial Services",
       "energia": "Energy",
       "energía": "Energy",
       "utilities": "Utilities",
       "servicios publicos": "Utilities",
       "salud": "Healthcare",
       "tecnologia": "Technology",
       "tecnología": "Technology",
       "industria": "Industrials",
       "inmobiliario": "Real Estate",
       "telecomunicaciones": "Communication Services",
       "materiales basicos": "Basic Materials",
       "consumo ciclico": "Consumer Cyclical",
       "consumo defensivo": "Consumer Defensive",
   }

   def mapear_sector_con_dict(df: DataFrame, mapa: dict[str, str]) -> DataFrame:
       """Traduce sectores normalizados en minúscula; si no está en el mapa, conserva initcap."""
       clave = F.lower(F.trim(F.col("Sector")))
       expr_mapa = F.create_map([F.lit(x) for x in chain(*mapa.items())])
       return df.withColumn(
           "Sector",
           F.coalesce(expr_mapa[clave], F.initcap(F.trim(F.col("Sector")))),
       )
   ```
   *Fíjate en `F.coalesce(expr_mapa[clave], valor_original)`*: si una fila ya venía en inglés (`"Energy"`), el mapa devuelve `NULL` y `coalesce` conserva el valor original normalizado en lugar de borrarlo.

2. **`F.when(...).otherwise(...)` (ideal para 2–5 reglas o rangos numéricos):**
   ```python
   def clasificar_sentimiento(df: DataFrame) -> DataFrame:
       return df.withColumn(
           "Nivel_Sentimiento",
           F.when(F.col("Sentimiento") >= 60, "Optimista")
            .when(F.col("Sentimiento") >= 40, "Neutro")
            .otherwise("Pesimista"),
       )
   ```

3. **`join` con tabla de mapeo (ideal si el mapeo viene en otro CSV/JSON o tiene cientos de filas):**
   ```python
   # df_mapa tiene columnas ("Sector_Origen", "Sector_Estandar")
   df = (
       df.join(df_mapa, df["Sector"] == df_mapa["Sector_Origen"], how="left")
       .withColumn("Sector", F.coalesce(F.col("Sector_Estandar"), F.col("Sector")))
       .drop("Sector_Origen", "Sector_Estandar")
   )
   ```

#### E. Tratamiento de nulos (`isNull`, `dropna`, `fillna`)

```python
def contar_nulos_por_columna(df: DataFrame) -> DataFrame:
    """Devuelve 1 fila con el recuento de nulos de cada columna (muy útil para auditar)."""
    return df.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns
    ])

# Eliminar filas si falta alguna columna crítica (deja vivos nulos aceptables como Volume)
df = df.dropna(subset=["Fecha", "Sector", "Sentimiento"])

# Eliminar solo si TODA la fila es nula
df = df.dropna(how="all")

# Imputar nulos en columnas concretas
df = df.fillna({"Volume": 0, "Pais": "Desconocido"})
```

#### F. Eliminación de duplicados (`dropDuplicates`)

```python
# Duplicados exactos en todas las columnas (equivalente a df.distinct())
df = df.dropDuplicates()

# Duplicados por clave de negocio (mantiene 1 fila por cada par Fecha + Sector)
df = df.dropDuplicates(["Fecha", "Sector"])
```

> **Cuidado con el orden de operaciones:** **normaliza primero y deduplica después.** Si haces `dropDuplicates(["Fecha", "Sector"])` antes de `initcap(trim("Sector"))`, `"ENERGY"` y `"  Energy "` parecerán claves distintas y los duplicados sobrevivirán hasta Gold (donde multiplicarán filas al hacer `join`).

#### G. De formato ancho a formato largo (`unpivot`)

PySpark y Parquet están diseñados para tablas **largas** (muchas filas, pocas columnas). Si te dan un CSV donde cada empresa o sector es una columna (`Fecha | BBVA.MC | SAN.MC | IBE.MC`), usa `df.unpivot(...)`:

```python
def despivotar_a_largo(
    df_ancho: DataFrame,
    cols_id: list[str],
    cols_valor: list[str] | None = None,
    col_variable: str = "Ticker",
    col_valor: str = "Close",
) -> DataFrame:
    """Convierte columnas horizontales en filas (Wide -> Long)."""
    return df_ancho.unpivot(
        ids=cols_id,
        values=cols_valor,           # None = todas las columnas excepto ids
        variableColumnName=col_variable,
        valueColumnName=col_valor,
    )
```

| Parámetro de `unpivot` | Significado | Ejemplo |
| :--- | :--- | :--- |
| `ids` | Columnas fijas que se repiten en cada fila generada. | `["Fecha"]` |
| `values` | Lista de columnas a colapsar en filas (`None` = todas las demás). Deben tener tipos compatibles. | `["BBVA.MC", "SAN.MC"]` o `None` |
| `variableColumnName` | Nombre de la nueva columna que guarda los antiguos encabezados. | `"Ticker"` |
| `valueColumnName` | Nombre de la nueva columna que guarda el valor de la celda. | `"Close"` |

#### H. Filtros de rango y detección de outliers

```python
# 1. Filtro por regla de dominio (ej. sentimiento válido en [0, 100], precios positivos)
df = df.filter((F.col("Sentimiento") >= 0) & (F.col("Sentimiento") <= 100))

# 2. Detección estadística con cuartiles (approxQuantile) + regla IQR
def marcar_outliers_iqr(df: DataFrame, columna: str) -> DataFrame:
    q1, q3 = df.approxQuantile(columna, [0.25, 0.75], 0.01)
    iqr = q3 - q1
    lim_inf, lim_sup = q1 - 1.5 * iqr, q3 + 1.5 * iqr
    return df.withColumn(
        f"{columna}_Outlier",
        F.when((F.col(columna) < lim_inf) | (F.col(columna) > lim_sup), True).otherwise(False),
    )
```

> **Cuidado con filtros booleanos en PySpark:** usa siempre operadores bit a bit `&` (AND), `|` (OR) y `~` (NOT) con **paréntesis alrededor de cada condición**: `(F.col("a") > 0) & (F.col("b") < 10)`. Nunca uses `and` / `or` de Python ni olvides los paréntesis (fallan por precedencia de operadores).

---

### 4.4. Validación sistemática con conteos

Antes de dar por buena la capa Silver, comprueba siempre cuatro números (puedes empaquetarlo en una función del modelo):

1. **Filas Bronze vs. Silver:** saber exactamente cuántas se eliminaron (por duplicados, nulos o fuera de rango) y poder justificarlo.
2. **Nulos en columnas clave = 0:** `df.filter(F.col("Fecha").isNull() | F.col("Sector").isNull()).count() == 0`.
3. **Unicidad de la clave primaria:** `df.count() == df.select("Fecha", "Sector").distinct().count()`.
4. **Cardinalidad y rangos coherentes:** `df.select(F.min("Fecha"), F.max("Fecha"), F.min("Sentimiento"), F.max("Sentimiento"))` y `df.select("Sector").distinct()`.

---

## 5. Operaciones transaccionales en Delta Lake

### 5.1. Transaction log (`_delta_log`) y garantías ACID

Cada escritura, borrado, actualización o `MERGE` en Delta crea un nuevo fichero JSON numerado dentro de `_delta_log/` (`00000000000000000000.json`, `00000000000000000001.json`…). Ese log **no copia toda la tabla**: solo apunta qué ficheros Parquet se añaden (`add`) o dejan de estar activos (`remove`), junto con los metadatos del esquema.

Esto aporta las **4 garantías ACID**:
- **Atomicidad:** una operación se confirma completa en el log o no se confirma nada (si falla un `append` por error de esquema, no deja basura ni crea versión).
- **Consistencia:** el esquema y las reglas se cumplen al pasar de una versión válida a la siguiente.
- **Aislamiento:** dos procesos simultáneos no ven estados intermedios corruptos.
- **Durabilidad:** una vez escrito el commit JSON, el cambio persiste.

---

### 5.2. `MERGE` idempotente (insert y upsert)

`MERGE` cruza una tabla Delta destino (`d`) con un DataFrame de datos entrantes (`n`) por una clave y decide qué hacer con cada fila en una única transacción atómica:

```python
from delta.tables import DeltaTable

destino = DeltaTable.forPath(spark, ruta_delta)

# Caso 1: Solo insertar claves nuevas (ignora las que ya existen)
(
    destino.alias("d")
    .merge(nuevos.alias("n"), "d.Ticker = n.Ticker AND d.Date = n.Date")
    .whenNotMatchedInsertAll()
    .execute()
)

# Caso 2: Upsert completo (actualiza si existe la clave, inserta si es nueva)
(
    destino.alias("d")
    .merge(nuevos.alias("n"), "d.Ticker = n.Ticker AND d.Date = n.Date")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# Caso 3: Mapeo explícito de columnas (cuando solo quieres actualizar algunos campos o los nombres difieren)
(
    destino.alias("d")
    .merge(nuevos.alias("n"), "d.Ticker = n.Ticker AND d.Date = n.Date")
    .whenMatchedUpdate(set={"Close": "n.Close", "Volume": "n.Volume"})
    .whenNotMatchedInsert(values={
        "Ticker": "n.Ticker",
        "Date": "n.Date",
        "Close": "n.Close",
        "Volume": "n.Volume",
    })
    .execute()
)
```

| Método | Cuándo usarlo |
| :--- | :--- |
| `whenNotMatchedInsertAll()` | Carga incremental pura: todas las columnas coinciden y no quieres sobrescribir históricos ya guardados. |
| `whenMatchedUpdateAll()` | Upsert: si llega una corrección de un registro existente, actualiza todas sus columnas. |
| `whenMatchedUpdate({...})` / `whenNotMatchedInsert({...})` | Cuando solo quieres tocar ciertas columnas o el origen tiene nombres distintos al destino. |

> **Cuidado con `MERGE`:** el DataFrame `nuevos` **no debe tener claves duplicadas** dentro del propio lote entrante. Si `nuevos` trae dos filas con el mismo `(Ticker, Date)` y usas `whenMatchedUpdate`, Delta lanzará `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`. Solución: aplica `nuevos.dropDuplicates(["Ticker", "Date"])` antes del `merge`.

---

### 5.3. `DELETE` y `UPDATE`

A diferencia de `MERGE` (que cruza dos tablas), `DELETE` y `UPDATE` operan sobre **una sola tabla Delta** existente:

```python
destino = DeltaTable.forPath(spark, ruta_delta)

# Borrar filas que cumplen una condición SQL (o expresión F.col(...))
destino.delete("Ticker = 'BBVA.MC'")

# Actualizar columnas de las filas que cumplen la condición
# Ojo: los valores del diccionario 'set' son expresiones SQL en string (los strings van entre comillas simples)
destino.update(
    condition="Ticker = 'UNI.MC' AND Close < 1.0",
    set={"Close": "0.0", "Sector": "'Financial Services'"},
)
```

> **Cuidado:** En `update(set=...)`, cada valor del diccionario es una **expresión SQL**. Para asignar un número se pasa `"0"` o `"Close * 1.1"`; para asignar un literal de texto hay que rodearlo con comillas simples dentro del string: `"'Desconocido'"` (o usar `F.lit("Desconocido")`).

---

### 5.4. Schema enforcement vs. `mergeSchema` vs. `overwriteSchema`

Por defecto Delta aplica **schema enforcement**: rechaza con `AnalysisException` cualquier escritura cuyo esquema no coincida con el de la tabla existente (protege frente a errores accidentales).

| Opción | Modo habitual | Qué hace | Cuándo usarla |
| :--- | :--- | :--- | :--- |
| *(ninguna)* | `append` / `overwrite` | Rechaza columnas nuevas o cambios de tipo. | Por defecto (seguridad). |
| `.option("mergeSchema", "true")` | `append` o `overwrite` | **Añade** las columnas nuevas al esquema de la tabla (las filas antiguas quedan con `NULL` en esas columnas). | Evolución de esquema (Ej5b, añadir columnas calculadas al hecho en Ej12). |
| `.option("overwriteSchema", "true")` | **Solo** `overwrite` | **Reemplaza por completo** el esquema anterior (permite eliminar columnas o cambiar tipos). | Cuando reconstruyes Gold desde cero (Ej10) y quieres eliminar columnas viejas o cambiar tipos. |

```python
# Evolución de esquema (añade columna Close_mas5 sin perder esquema previo)
(
    df_con_nueva_col.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .save(ruta_delta)
)

# Reemplazo completo de esquema (solo compatible con overwrite)
(
    df_nuevo_esquema.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(ruta_delta)
)
```

---

### 5.5. `history()`, time travel (`versionAsOf`) y `restoreToVersion()`

Cada commit genera una versión entera incremental (`0, 1, 2, ...`).

```python
tabla = DeltaTable.forPath(spark, ruta_delta)

# 1. Ver el historial completo (ordenado de más reciente a más antigua)
tabla.history().select("version", "timestamp", "operation").show(truncate=False)

# 2. Extraer el número de la versión actual como int en Python
version_actual = tabla.history(1).select("version").collect()[0]["version"]

# 3. Time travel: SOLO LEE la versión antigua (la tabla actual NO cambia)
df_v1 = (
    spark.read.format("delta")
    .option("versionAsOf", 1)
    .load(ruta_delta)
)

# 4. RESTORE: DEJA la tabla realmente como estaba en la versión 1
#    Crea un commit nuevo (operación RESTORE); NO borra el historial.
tabla.restoreToVersion(1)
```

> **Diferencia clave de examen (`versionAsOf` vs. `restoreToVersion`):**
> - `option("versionAsOf", v)` es **solo lectura**: demuestra que los datos siguen recuperables y te devuelve un DataFrame de esa foto pasada, pero si otro proceso lee la tabla después, sigue viendo el estado actual (con el borrado o el error).
> - `restoreToVersion(v)` **restaura la tabla** al estado de la versión `v` generando una **nueva versión** en el historial (`operation = RESTORE`). El historial completo se conserva.

---

### 5.6. Mantenimiento: `OPTIMIZE` y `VACUUM`

Tras muchos `append`, `MERGE` y `DELETE`, la carpeta acumula pequeños ficheros Parquet y ficheros antiguos que ya no están activos en la última versión.

```python
tabla = DeltaTable.forPath(spark, ruta_delta)

# Compacta ficheros pequeños en ficheros más grandes para acelerar las lecturas
tabla.optimize().executeCompaction()

# Elimina físicamente ficheros obsoletos con antigüedad > retención (por defecto 168 h = 7 días)
tabla.vacuum()
```

> **Cuidado con `VACUUM`:**
> - Una vez que `VACUUM` borra ficheros antiguos, **pierdes el time travel hacia esas versiones**. Por eso el time travel de Delta no sustituye a una copia de seguridad.
> - Si en un entorno de pruebas necesitas vaciar con retención `0` horas (`tabla.vacuum(0)`), Delta bloquea esa operación por seguridad salvo que desactives la comprobación con `spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")`. En producción no se desactiva nunca.

---

## 6. Capa Gold: modelo en estrella, joins, ventanas y exportación

### 6.1. Hechos frente a dimensiones

La capa Gold abandona la organización por fuente y adopta un **modelo en estrella** pensado para responder preguntas analíticas en Power BI: una tabla central de **hechos** rodeada de tablas de **dimensiones** unidas por sus claves (`1 : N`).

> **Regla de oro del profesor:**
> - Si el dato lo vas a **sumar, promediar o medir** → es una **medida** y va en la **tabla de hechos**.
> - Si el dato lo vas a usar para **filtrar, agrupar o etiquetar ejes** → es un **atributo** y va en una **dimensión**.

| Tabla en Gold | Tipo | Granularidad (1 fila =) | Columnas típicas |
| :--- | :--- | :--- | :--- |
| **`hecho_cotizacion`** | Hecho (Fact) | Una empresa en un día `(Ticker, Date)` | Claves (`Ticker`, `Sector`, `Date`) + medidas (`Open`, `High`, `Low`, `Close`, `Adj_Close`, `Volume`, `Dividends`, `Stock_Splits`, `Sentimiento`, `Retorno_Diario_Pct`, `Rango_Dia_Pct`, `Variacion_Intradia_Pct`). |
| **`dim_empresa`** | Dimensión | Una empresa (`Ticker` único) | `Ticker`, `Nombre`, `Sector`, `Industria`, `Pais`, `MarketCap`, `Beta`, `DividendYield`, `RecomendacionMedia`. |
| **`dim_sector`** | Dimensión | Un sector (`Sector` único) | `Sector` (y opcionalmente descripción o grupo macro). |
| **`dim_fecha`** | Dimensión | Un día (`Date` único) | `Date`, `Anio`, `Trimestre`, `Mes`, `Nombre_Mes`, `Dia_Semana`, `Dia_Semana_Num`. |

---

### 6.2. Construcción del modelo en estrella (`GoldDataModel`)

```python
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


class GoldDataModel:
    """Construye las tablas del modelo en estrella, auditorías anti-join y métricas derivadas."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def construir_dim_empresa(self, df_empresa: DataFrame) -> DataFrame:
        return df_empresa.dropDuplicates(["Ticker"])

    def construir_dim_sector(self, df_empresa: DataFrame) -> DataFrame:
        return df_empresa.select("Sector").dropna().dropDuplicates().orderBy("Sector")

    def construir_dim_fecha(self, df_precios: DataFrame, col_fecha: str = "Date") -> DataFrame:
        """Una fila por fecha con atributos listos para filtrar y ordenar en Power BI."""
        return (
            df_precios.select(col_fecha).dropna().dropDuplicates()
            .withColumn("Anio", F.year(col_fecha))
            .withColumn("Trimestre", F.quarter(col_fecha))
            .withColumn("Mes", F.month(col_fecha))
            .withColumn("Nombre_Mes", F.date_format(col_fecha, "MMMM"))
            .withColumn("Dia_Semana", F.date_format(col_fecha, "EEEE"))
            # F.weekday(): 0 = lunes ... 6 = domingo -> +1 deja 1 = lunes ... 7 = domingo
            .withColumn("Dia_Semana_Num", F.weekday(col_fecha) + 1)
            .orderBy(col_fecha)
        )

    def anadir_sector(self, df_precios: DataFrame, df_empresa: DataFrame) -> DataFrame:
        return df_precios.join(df_empresa.select("Ticker", "Sector"), on="Ticker", how="left")

    def construir_hecho(
        self, df_precios: DataFrame, df_empresa: DataFrame, df_sentimiento: DataFrame
    ) -> DataFrame:
        """Cruza precios -> empresa (para obtener Sector) -> sentimiento por (Sector, Date)."""
        sentimiento = df_sentimiento.withColumnRenamed("Fecha", "Date")
        return self.anadir_sector(df_precios, df_empresa).join(
            sentimiento, on=["Sector", "Date"], how="left"
        )
```

> **Truco para Power BI:** incluye siempre `Dia_Semana_Num` (`F.weekday("Date") + 1`, donde lunes = 1 y domingo = 7) y `Mes` (1..12) en `dim_fecha`. Así en Power BI podrás configurar *Ordenar por columna* y evitar que lunes/martes o enero/febrero aparezcan ordenados alfabéticamente.

> **Cuidado con la cardinalidad al construir el hecho:** comprueba siempre `hecho.count() == df_precios.count()`.
> - Si `hecho.count() > df_precios.count()`, una dimensión o el sentimiento tiene **claves duplicadas** y el `join` ha multiplicado filas (¡error grave que distorsiona todas las sumas y medias en Power BI!).
> - Si `hecho.count() < df_precios.count()`, has usado un `inner join` donde debías usar un `left join` y has perdido cotizaciones sin avisar.

---

### 6.3. Joins y auditoría con `left_anti`

| `how=` | Qué conserva | Uso típico en MDAT |
| :--- | :--- | :--- |
| `"inner"` | Solo las filas que coinciden en ambas tablas. | Cruces donde solo interesan registros completos en ambos lados. |
| `"left"` | Todas las filas de la izquierda; rellena con `NULL` si no hay pareja a la derecha. | Construir el hecho desde precios sin perder días sin sentimiento. |
| `"right"` | Todas las filas de la derecha; `NULL` si no hay pareja a la izquierda. | Poco habitual (se suele invertir el orden y usar `left`). |
| `"outer"` / `"full"` | Todas las filas de ambas tablas. | Comparar listas de sectores entre dos fuentes para ver qué falta en cada lado. |
| **`"left_anti"`** | **Solo las filas de la izquierda que NO tienen pareja en la derecha** (no añade columnas de la derecha). | **Auditar qué no cruza** entre precios y sentimiento antes o después de construir Gold. |

```python
def precios_sin_sentimiento(
    self, df_precios: DataFrame, df_empresa: DataFrame, df_sentimiento: DataFrame
) -> DataFrame:
    """Cotizaciones que NO tienen sentimiento para su (Sector, Date)."""
    precios = self.anadir_sector(df_precios, df_empresa)
    sentimiento = df_sentimiento.withColumnRenamed("Fecha", "Date")
    return precios.join(sentimiento, on=["Sector", "Date"], how="left_anti")

def sentimiento_sin_precios(
    self, df_precios: DataFrame, df_empresa: DataFrame, df_sentimiento: DataFrame
) -> DataFrame:
    """Filas de sentimiento cuyo (Sector, Date) NO aparece en ningún precio del IBEX."""
    pares_precios = (
        self.anadir_sector(df_precios, df_empresa)
        .select("Sector", "Date")
        .dropDuplicates()
    )
    sentimiento = df_sentimiento.withColumnRenamed("Fecha", "Date")
    return sentimiento.join(pares_precios, on=["Sector", "Date"], how="left_anti")
```

> **Truco:** Al pasar `on="Ticker"` o `on=["Sector", "Date"]` (en lugar de `df1.Ticker == df2.Ticker`), Spark **elimina automáticamente la columna clave duplicada** y te ahorras el temido error `Reference 'Ticker' is ambiguous`. Por eso conviene renombrar antes (`withColumnRenamed("Fecha", "Date")`) para que ambas tablas compartan exactamente el nombre de clave.

---

### 6.4. Funciones ventana: `lag`, medias móviles y `rank`

Una función ventana calcula un valor para cada fila **mirando un grupo de filas relacionadas** (`partitionBy`) en un **orden concreto** (`orderBy`), **sin colapsar** el DataFrame como hace `groupBy`.

```python
from pyspark.sql import Window, functions as F

def anadir_metricas_ventana(self, df: DataFrame) -> DataFrame:
    """Añade métricas de volatilidad, retorno diario, media móvil y ranking diario."""
    por_empresa = Window.partitionBy("Ticker").orderBy("Date")
    ventana_5d = por_empresa.rowsBetween(-4, 0)  # Fila actual + 4 sesiones anteriores
    por_dia = Window.partitionBy("Date").orderBy(F.desc("Retorno_Diario_Pct"))

    return (
        df
        # 1. Columnas fila a fila (sin ventana)
        .withColumn("Rango_Dia_Pct", (F.col("High") - F.col("Low")) / F.col("Open") * 100)
        .withColumn("Variacion_Intradia_Pct", (F.col("Close") - F.col("Open")) / F.col("Open") * 100)
        # 2. lag(): trae el valor de la fila anterior dentro de la MISMA empresa
        .withColumn("Prev_Close", F.lag("Adj_Close", 1).over(por_empresa))
        .withColumn(
            "Retorno_Diario_Pct",
            (F.col("Adj_Close") / F.col("Prev_Close") - 1) * 100,
        )
        # 3. Media móvil de 5 sesiones (filas [-4, 0])
        .withColumn("Media_Movil_5d", F.avg("Close").over(ventana_5d))
        # 4. Ranking de mayor retorno dentro de cada día
        .withColumn("Rank_Dia", F.dense_rank().over(por_dia))
        .drop("Prev_Close")
    )
```

| Función ventana | Qué devuelve | Caso de uso clásico |
| :--- | :--- | :--- |
| `F.lag("col", 1).over(w)` | Valor de la fila anterior (`NULL` en la 1.ª fila de cada partición). | Retorno diario, variación día a día, comparar con sentimiento de ayer. |
| `F.lead("col", 1).over(w)` | Valor de la fila siguiente (`NULL` en la última fila). | Ver si el sentimiento de hoy anticipa el retorno de mañana. |
| `F.avg("col").over(w.rowsBetween(-6, 0))` | Media móvil de las últimas 7 filas. | Suavizar precios o sentimiento (SMA-5, SMA-20). |
| `F.row_number().over(w)` | `1, 2, 3, 4...` sin empates. | Quedarse con el último registro por clave (deduplicación ordenada). |
| `F.rank().over(w)` | `1, 2, 2, 4...` (salta posiciones tras empate). | Clasificaciones estándar. |
| `F.dense_rank().over(w)` | `1, 2, 2, 3...` (sin saltos tras empate). | Top-3 empresas por sector o día. |

> **Cuidado con `lag()` sin `partitionBy`:** si solo pones `Window.orderBy("Date")` en una tabla con varias empresas, Spark mezclará el precio de ayer de `BBVA.MC` con el de hoy de `SAN.MC`. En formato largo, **siempre `Window.partitionBy("Ticker").orderBy("Date")`**.

---

### 6.5. Exportación a Parquet para Power BI (`coalesce(1)`)

Power BI Desktop en modo local no lee directamente el `_delta_log` con el conector básico de Carpeta, así que se exporta cada tabla de Gold a **Parquet plano** en `data/export/gold/<tabla>`:

```python
def exportar_gold_para_powerbi(self) -> None:
    tablas = {
        GOLD_PATH_HECHO: EXPORT_PATH_HECHO,
        GOLD_PATH_DIM_EMPRESA: EXPORT_PATH_DIM_EMPRESA,
        GOLD_PATH_DIM_SECTOR: EXPORT_PATH_DIM_SECTOR,
        GOLD_PATH_DIM_FECHA: EXPORT_PATH_DIM_FECHA,
    }
    for origen_delta, destino_parquet in tablas.items():
        df = self.lake.leer_delta(origen_delta)
        self.lake.exportar_parquet(df, destino_parquet)  # df.coalesce(1).write.mode("overwrite").parquet(...)
        nombre = destino_parquet.rsplit("/", 1)[-1]
        self.view.mostrar_mensaje(f"{nombre}: {self.lake.leer_parquet(destino_parquet).count()} filas exportadas")
```

**¿Por qué `coalesce(1)` y carpetas separadas?**
- `coalesce(1)` junta las particiones en **un único fichero `.parquet`** por tabla sin hacer shuffle completo (a diferencia de `repartition(1)`), evitando decenas de part-files vacíos al conectar Power BI.
- Una carpeta por tabla (hecho + dimensiones) mantiene el **modelo en estrella limpio**, sin repetir atributos de empresa en cada fila de cotización y sin mezclar `_delta_log`.

---

## 7. Receta del examen: de CSV sucio a gold en estrella en 45 minutos

En el examen real dispones de unas **2 horas totales** para los 3 bloques (PySpark MVC + Power BI + ML). Dedica **~45 minutos** al Bloque 1 siguiendo este guion cronometrado:

### Minutos 0–10: Esqueleto MVC y verificación
1. Crea el árbol `src/{config,models,views,controllers}/` con sus `__init__.py` y `main.py`.
2. Copia `paths.py`, `spark_session.py`, `delta_lake.py` y `console_view.py`.
3. Ejecuta `python main.py` con un `Ej0` mínimo para comprobar que **Spark 4.0.1 + Delta 4.0.1 arrancan sin errores de Java ni Python**.

### Minutos 10–18: Ingesta a Bronze y operaciones Delta
4. Crea los métodos de lectura cruda en tus modelos (`leer_csv` con `header=True, sep=";"`, `leer_json` con `multiLine=True`). **No abras el CSV a mano si es grande; inspecciónalo con `printSchema()` y `show(10, truncate=False)`.**
5. Guarda cada fuente en su carpeta de `data/lake/bronze/<fuente>` (en Parquet o directamente en Delta según pida el enunciado). Si pide empezar en Parquet, convierte con `convertToDelta(spark, f"parquet.\`{ruta}\`")`.
6. Si el enunciado pide `MERGE`, `mergeSchema`, `DELETE`, `history()`, `versionAsOf` o `RESTORE`, usa los métodos ya escritos en `DeltaLakeModel`.

### Minutos 18–28: Capa Silver (limpieza y validación)
7. Lee siempre desde **Bronze** (no desde `data/raw/`).
8. Aplica la limpieza **en este orden exacto**:
   1. Normalizar texto (`trim`, `regexp_replace` de espacios múltiples, `initcap` o mapeo ES→EN con `create_map`).
   2. Despivotar con `unpivot` (solo si el origen viene en formato ancho).
   3. Reemplazar comas decimales (`regexp_replace(",", ".")`) y tipar con `.try_cast("double")`.
   4. Tipar fechas con `F.to_date(...)` o `F.coalesce(F.try_to_timestamp(..., fmt).cast("date"), ...)`.
   5. Filtrar rangos inválidos / outliers si aplica.
   6. `dropna(subset=[...])` sobre las columnas clave y obligatorias.
   7. `dropDuplicates([clave1, clave2])` **al final** (después de normalizar).
9. Guarda en `data/lake/silver/<fuente>` en Delta (`overwrite`) y **verifica conteos**: filas bronze vs. silver, 0 nulos en clave, 0 duplicados por clave.

### Minutos 28–38: Capa Gold (estrella + auditoría + ventanas)
10. Construye las dimensiones (`dim_fecha`, `dim_empresa`, `dim_sector`) con claves únicas.
11. Ejecuta `left_anti` en ambas direcciones para ver qué no cruza (y comentar por qué).
12. Construye el hecho partiendo de la tabla transaccional principal con `left join` (comprueba `hecho.count() == silver_principal.count()`).
13. Añade columnas derivadas con `Window.partitionBy(...).orderBy(...)` (`lag`, media móvil, porcentaje de rango/variación).
14. Guarda las tablas en `data/lake/gold/<tabla>` en Delta con `overwriteSchema=True`.

### Minutos 38–45: Exportación y checklist final
15. Exporta cada tabla de Gold a `data/export/gold/<tabla>` con `coalesce(1).write.mode("overwrite").parquet(...)`.
16. Pasa el **checklist final antes de pasar a Power BI**:
    - [ ] ¿Ninguna ruta absoluta en todo el proyecto? (buscar `C:\`, `/home/`, `/Users/`).
    - [ ] ¿`SparkSession` en su propio módulo `src/config/spark_session.py`?
    - [ ] ¿Toda la lógica de datos en `src/models/` y todos los `print`/`show` en `src/views/`?
    - [ ] ¿Cada ejercicio etiquetado con `# EjX` + `print("EjX")` en `main.py`?
    - [ ] ¿Sin `print` de depuración ni `show()` extra que el enunciado no pidió?
    - [ ] ¿Todas las reflexiones/comentarios solicitados se imprimen por consola?
    - [ ] ¿`python main.py` corre limpio de arriba abajo y termina con `spark.stop()`?

---

## 8. Errores frecuentes y cómo salir de ellos

| Error exacto en consola | Causa habitual | Solución inmediata |
| :--- | :--- | :--- |
| `AnalysisException: [PATH_NOT_FOUND] Path does not exist: ...` | Ruta relativa mal construida o ejecutaste `python` desde una subcarpeta distinta a la raíz. | Usa `PROJECT_ROOT = Path(__file__).resolve().parents[2]` en `paths.py` y ejecuta desde la raíz del proyecto. Verifica mayúsculas/minúsculas del nombre del fichero. |
| `AnalysisException: [AMBIGUOUS_REFERENCE] Reference 'Date' is ambiguous` | Hiciste `df1.join(df2, df1.Date == df2.Date)` y ahora existen dos columnas llamadas `Date`. | Renombra antes y usa **`on="Date"`** (o `on=["Sector", "Date"]`), o usa alias `df1.alias("a").join(df2.alias("b"), ...)` y selecciona `F.col("a.Date")`. |
| `AnalysisException: A schema mismatch detected when writing to the Delta table` | Intentas escribir columnas nuevas o tipos distintos sobre una tabla Delta ya existente (schema enforcement). | Si quieres añadir columnas: `.option("mergeSchema", "true")`. Si quieres reemplazar el esquema completo en `overwrite`: `.option("overwriteSchema", "true")`. |
| `AnalysisException: Union can only be performed on tables with the same number of columns` | Usaste `df1.union(df2)` con columnas en distinto orden o distinto número. | Usa `df1.unionByName(df2)` (alinea por nombre) o `df1.unionByName(df2, allowMissingColumns=True)`. |
| `DELTA_CANNOT_CREATE_LOG_PATH` / `not a Delta table` al re-ejecutar | Mezclaste escrituras Parquet y Delta en la misma carpeta, o intentaste `DeltaTable.forPath(...)` sobre una carpeta Parquet sin convertir. | Borra la carpeta temporal de bronze si cambias de formato, o ejecuta `convertToDelta` una vez y a partir de ahí usa siempre `.format("delta")`. |
| `DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES` | Una columna tiene espacios o caracteres prohibidos por Delta (ej. `Stock Splits` de `yfinance`). | Renombra columnas antes de guardar: `c.replace(" ", "_")` (ej. `Stock_Splits`, `Adj_Close`). |
| `NumberFormatException: [CAST_INVALID_INPUT]` o `DateTimeException: [CANNOT_PARSE_TIMESTAMP]` | En **Spark 4.0** el modo ANSI está activo: `.cast("double")` o `F.to_date(...)` falla en vez de devolver `NULL` ante textos corruptos o fechas de otro formato. | Sustituye `.cast(...)` por **`.try_cast(...)`** y `F.to_date(c, fmt)` por **`F.try_to_timestamp(c, F.lit(fmt)).cast("date")`**, y luego aplica `dropna()`. |
| `AttributeError: 'NoneType' object has no attribute 'show'` | Escribiste `df = df.show()` o `df = df.printSchema()` (`.show()` devuelve `None`). | Nunca asignes el retorno de `.show()` ni `.printSchema()`. |
| La transformación "no hace nada" (la columna sigue igual) | Los DataFrames en Spark son **inmutables**: escribiste `df.withColumn(...)` sin reasignar `df = ...`. | Reasigna siempre: `df = df.withColumn(...)` o encadena con paréntesis `(df.withColumn(...).filter(...))`. |
| `ParseException` en `convertToDelta` | Faltan backticks alrededor de la ruta o sobran espacios dentro de `` parquet.`ruta` ``. | Escribe exactamente `DeltaTable.convertToDelta(spark, f"parquet.`{ruta}`")` sin espacios dentro de los backticks. |
| `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` | El DataFrame de nuevos datos tiene duplicados en la clave de cruce del `MERGE`. | Haz `nuevos = nuevos.dropDuplicates(claves)` justo antes de llamar a `.merge(...)`. |
| `TypeError: Column is not iterable` o error de operador en `filter` | Usaste `and`/`or` de Python en lugar de `&`/`|` o faltaron paréntesis. | Escribe `df.filter((F.col("a") > 0) & (F.col("b") <= 100))`. |
