"""Crea los datos de práctica de las 16 preguntas a partir de la gold del repo.

En el examen los datos NO vienen en CSV, así que aquí se generan en JSON Lines
(un objeto por línea), con la fecha como texto dd/MM/yyyy para practicar el StructType.

Ejecutar una vez, desde la raíz del repo y con el entorno aplicacion2026:
    python examen/2_preguntas_profe/preparar_datos.py

Crea en examen/2_preguntas_profe/datos/:
    cotizaciones.json  -> una fila por empresa y día: Ticker, Fecha, Sector, Open, High, Low, Close, Volume
    empresas.json      -> una fila por empresa: Ticker, Nombre, Sector, Industria, MarketCap, Beta, DividendYield
"""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parents[1]
GOLD = RAIZ / "data" / "export" / "gold"
DATOS = AQUI / "datos"


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    if "JAVA_HOME" not in os.environ and os.path.exists(os.path.join(sys.prefix, "Library", "bin", "java.exe")):
        os.environ["JAVA_HOME"] = os.path.join(sys.prefix, "Library")   # Java del entorno conda
    spark = SparkSession.builder.appName("PrepararDatos").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    DATOS.mkdir(exist_ok=True)

    hechos = (spark.read.parquet((GOLD / "hecho_cotizacion").as_posix())
              .select("Ticker",
                      F.date_format("Date", "dd/MM/yyyy").alias("Fecha"),
                      "Sector", "Open", "High", "Low", "Close", "Volume")
              .orderBy("Ticker", F.to_date("Fecha", "dd/MM/yyyy")))
    empresas = (spark.read.parquet((GOLD / "dim_empresa").as_posix())
                .select("Ticker", "Nombre", "Sector", "Industria", "MarketCap", "Beta", "DividendYield")
                .orderBy("Ticker"))

    # toPandas + to_json para obtener UN solo fichero (Spark escribiría una carpeta de part-*.json)
    hechos.toPandas().to_json(DATOS / "cotizaciones.json", orient="records", lines=True, force_ascii=False)
    empresas.toPandas().to_json(DATOS / "empresas.json", orient="records", lines=True, force_ascii=False)
    # pandas escribe las barras como "\/" (JSON válido pero feo): las dejamos como "/"
    for fichero in ("cotizaciones.json", "empresas.json"):
        ruta = DATOS / fichero
        ruta.write_text(ruta.read_text(encoding="utf-8").replace("\\/", "/"), encoding="utf-8")
    print("Creados:", DATOS / "cotizaciones.json", "y", DATOS / "empresas.json")
    spark.stop()


if __name__ == "__main__":
    main()
