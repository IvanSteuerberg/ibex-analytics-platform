"""Sesión de Spark (con Delta) y rutas del simulacro v2."""
import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

V2 = Path(__file__).resolve().parents[1]          # examen/v2
DATOS = V2 / "datos"
SALIDA = V2 / "salida"

JSON_EMPRESAS = (DATOS / "innovacion_empresas.json").as_posix()
JSON_2025 = (DATOS / "innovacion_2025.json").as_posix()
CSV_REVISION = (SALIDA / "csv_revision").as_posix()
DELTA_INNOVACION = (SALIDA / "lake" / "innovacion").as_posix()
MODELO_CLUSTERING = (SALIDA / "modelo_clustering").as_posix()
MLRUNS = SALIDA / "mlruns"


def get_spark(app_name: str = "ExamenV2") -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    if "JAVA_HOME" not in os.environ:
        conda_java = os.path.join(sys.prefix, "Library")
        if os.path.exists(os.path.join(conda_java, "bin", "java.exe")):
            os.environ["JAVA_HOME"] = conda_java

    builder = (SparkSession.builder.appName(app_name).master("local[*]")
               # Por defecto, tras un shuffle (dropDuplicates, groupBy, join) quedan 200 particiones.
               # Con datos pequeños en local eso son 200 tareas casi vacías por cada iteración de
               # KMeans/GMM: el Ej5 pasa de ~60 s a pocos segundos por intento con 8.
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.spark.util.ShutdownHookManager", jvm.org.apache.logging.log4j.Level.OFF)
    return spark
