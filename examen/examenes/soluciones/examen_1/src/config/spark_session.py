"""Configuración centralizada de SparkSession con soporte para Delta Lake."""
import os
import sys
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "Examen1_IBEX") -> SparkSession:
    """Crea y devuelve una SparkSession local configurada para Delta Lake."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    if "JAVA_HOME" not in os.environ:
        for candidato in (os.path.join(sys.prefix, "Library"), sys.prefix):
            java_bin = os.path.join(candidato, "bin", "java.exe" if os.name == "nt" else "java")
            if os.path.exists(java_bin):
                os.environ["JAVA_HOME"] = candidato
                break

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
