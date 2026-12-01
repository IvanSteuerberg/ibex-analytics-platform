"""Configuración común a todos los bloques del examen: sesión de Spark (con Delta) y rutas.

Cada bloque se ejecuta por separado desde la raíz del repo, por ejemplo:
    python examen/4_simulacros/v1_tipo_10pts/solucion/bloque1_spark.py
"""
import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# Raíz del repo (examen/4_simulacros/v1_tipo_10pts/solucion/comun.py -> 2 niveles arriba)
RAIZ = Path(__file__).resolve().parents[4]

# --- Datos de entrada (los mismos de las prácticas) ---
HECHOS_PARQUET = (RAIZ / "data" / "export" / "gold" / "hecho_cotizacion").as_posix()
DIM_EMPRESA_PARQUET = (RAIZ / "data" / "export" / "gold" / "dim_empresa").as_posix()
SENTIMIENTO_CSV = (RAIZ / "data" / "raw" / "sentimiento_ibex.csv").as_posix()

# --- Salidas del examen (no se mezclan con el lake de las prácticas) ---
SALIDA = Path(__file__).resolve().parents[1] / "salida"
DELTA_PRECIOS = (SALIDA / "lake" / "precios").as_posix()
DELTA_SENTIMIENTO = (SALIDA / "lake" / "sentimiento").as_posix()
DELTA_FEATURES = (SALIDA / "lake" / "features").as_posix()
MLRUNS = SALIDA / "mlruns"


def get_spark(app_name: str = "ExamenIBEX") -> SparkSession:
    """SparkSession local con Delta Lake activado (igual que en la P1)."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    # Si no hay JAVA_HOME, usa el Java 17 instalado dentro del entorno conda
    if "JAVA_HOME" not in os.environ:
        conda_java = os.path.join(sys.prefix, "Library")
        if os.path.exists(os.path.join(conda_java, "bin", "java.exe")):
            os.environ["JAVA_HOME"] = conda_java

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    # Silencia el error de Windows al borrar la carpeta temporal de Spark al cerrar
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.spark.util.ShutdownHookManager", jvm.org.apache.logging.log4j.Level.OFF)
    return spark
