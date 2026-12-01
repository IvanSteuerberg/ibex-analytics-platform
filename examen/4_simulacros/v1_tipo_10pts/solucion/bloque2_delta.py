"""BLOQUE 2 - Data lake con Delta y limpieza (Práctica 1).

Entradas: data/export/gold/hecho_cotizacion y dim_empresa (Parquet), data/raw/sentimiento_ibex.csv.
Salidas:  examen/4_simulacros/v1_tipo_10pts/salida/lake/precios y examen/4_simulacros/v1_tipo_10pts/salida/lake/sentimiento (Delta).

El bloque se puede ejecutar varias veces: el Ej2-a escribe en modo overwrite y deja la tabla limpia.
"""
from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from comun import (DELTA_PRECIOS, DELTA_SENTIMIENTO, DIM_EMPRESA_PARQUET,
                   HECHOS_PARQUET, SENTIMIENTO_CSV, get_spark)

COLUMNAS_PRECIO = ["Ticker", "Date", "Open", "High", "Low", "Close", "Volume"]
CLAVE = ["Ticker", "Date"]


# ======================= Funciones (modelo) =======================

def leer_precios(spark) -> DataFrame:
    return spark.read.parquet(HECHOS_PARQUET).select(*COLUMNAS_PRECIO)


def escribir_delta(df: DataFrame, ruta: str, modo: str = "overwrite", merge_schema: bool = False):
    escritor = df.write.format("delta").mode(modo)
    if merge_schema:
        escritor = escritor.option("mergeSchema", "true")
    if modo == "overwrite":
        # Al reejecutar el bloque, la tabla puede tener una columna de más (Ej2-f): se reescribe el esquema
        escritor = escritor.option("overwriteSchema", "true")
    escritor.save(ruta)


def leer_delta(spark, ruta: str, version: int = None) -> DataFrame:
    lector = spark.read.format("delta")
    if version is not None:
        lector = lector.option("versionAsOf", version)
    return lector.load(ruta)


def merge_nuevos(spark, nuevos: DataFrame, ruta: str, claves: list):
    """Inserta solo las filas cuya clave no existe todavía (carga idempotente)."""
    condicion = " AND ".join(f"d.{c} = n.{c}" for c in claves)
    (DeltaTable.forPath(spark, ruta).alias("d")
        .merge(nuevos.alias("n"), condicion)
        .whenNotMatchedInsertAll()
        .execute())


def historial(spark, ruta: str) -> DataFrame:
    return DeltaTable.forPath(spark, ruta).history().select("version", "operation")


def version_actual(spark, ruta: str) -> int:
    return DeltaTable.forPath(spark, ruta).history(1).select("version").collect()[0][0]


def limpiar_sentimiento(df: DataFrame) -> DataFrame:
    """Sector normalizado, decimales con punto, tipos correctos, sin nulos ni duplicados."""
    return (df.withColumn("Sector", F.initcap(F.trim(F.col("Sector"))))
              .withColumn("Fecha", F.to_date(F.col("Fecha")))
              .withColumn("Sentimiento",
                          F.regexp_replace(F.col("Sentimiento"), ",", ".").cast("double"))
              .dropna()
              .dropDuplicates(["Fecha", "Sector"]))


# ======================= Ejercicios =======================

def main():
    spark = get_spark()
    precios = leer_precios(spark)

    # Ej2-a
    print("Ej2-a")
    hasta_septiembre = precios.filter(F.col("Date") <= "2026-09-30")
    escribir_delta(hasta_septiembre, DELTA_PRECIOS, modo="overwrite")
    print(f"Filas escritas: {leer_delta(spark, DELTA_PRECIOS).count()}")
    print(f"Versión actual: {version_actual(spark, DELTA_PRECIOS)}")

    # Ej2-b
    print("Ej2-b")
    antes = leer_delta(spark, DELTA_PRECIOS).count()
    merge_nuevos(spark, precios, DELTA_PRECIOS, CLAVE)
    despues_1 = leer_delta(spark, DELTA_PRECIOS).count()
    merge_nuevos(spark, precios, DELTA_PRECIOS, CLAVE)
    despues_2 = leer_delta(spark, DELTA_PRECIOS).count()
    print(f"Antes: {antes} | Tras 1er MERGE: {despues_1} (+{despues_1 - antes}) | Tras 2º MERGE: {despues_2}")
    print("El 2º MERGE no inserta nada: todas las claves (Ticker, Date) ya existen. La carga es idempotente.")

    # Ej2-c
    print("Ej2-c")
    version_antes_delete = version_actual(spark, DELTA_PRECIOS)
    print(f"Filas UNI.MC antes: {leer_delta(spark, DELTA_PRECIOS).filter(F.col('Ticker') == 'UNI.MC').count()}")
    DeltaTable.forPath(spark, DELTA_PRECIOS).delete("Ticker = 'UNI.MC'")
    print(f"Filas UNI.MC después: {leer_delta(spark, DELTA_PRECIOS).filter(F.col('Ticker') == 'UNI.MC').count()}")

    # Ej2-d
    print("Ej2-d")
    historial(spark, DELTA_PRECIOS).show(truncate=False)
    total_actual = leer_delta(spark, DELTA_PRECIOS).count()
    total_antiguo = leer_delta(spark, DELTA_PRECIOS, version=version_antes_delete).count()
    print(f"Filas actuales: {total_actual} | Filas en la versión {version_antes_delete} (versionAsOf): {total_antiguo}")
    DeltaTable.forPath(spark, DELTA_PRECIOS).restoreToVersion(version_antes_delete)
    print(f"Tras RESTORE a la versión {version_antes_delete}: {leer_delta(spark, DELTA_PRECIOS).count()} filas "
          f"(versión actual: {version_actual(spark, DELTA_PRECIOS)})")
    print("versionAsOf solo lee la versión antigua; RESTORE crea un commit nuevo que deja la tabla como estaba.")

    # Ej2-e
    print("Ej2-e")
    sent_raw = spark.read.option("header", True).option("sep", ";").csv(SENTIMIENTO_CSV)
    sent_raw.printSchema()
    sent = limpiar_sentimiento(sent_raw)
    escribir_delta(sent, DELTA_SENTIMIENTO, modo="overwrite")
    print(f"Sectores distintos en crudo: {sent_raw.select('Sector').distinct().count()} | "
          f"tras limpiar: {sent.select('Sector').distinct().count()}")
    print(f"Filas crudas: {sent_raw.count()} | Filas limpias: {sent.count()}")
    empresas = spark.read.parquet(DIM_EMPRESA_PARQUET).select("Sector").dropDuplicates()
    print("Sectores con sentimiento pero sin empresas del IBEX (left_anti):")
    sent.select("Sector").dropDuplicates().join(empresas, on="Sector", how="left_anti").show()

    # Ej2-f (opcional)
    print("Ej2-f")
    con_rango = leer_delta(spark, DELTA_PRECIOS).filter(F.col("Date") == "2026-10-30") \
        .withColumn("Rango", F.col("High") - F.col("Low"))
    # Contar ANTES de escribir: con_rango es perezoso y, si se cuenta después del append,
    # vuelve a leer la tabla y cuenta también las filas recién añadidas.
    n_nuevas = con_rango.count()
    try:
        escribir_delta(con_rango, DELTA_PRECIOS, modo="append")
    except AnalysisException as e:
        print(f"Rechazado por schema enforcement: {type(e).__name__}")
    escribir_delta(con_rango, DELTA_PRECIOS, modo="append", merge_schema=True)
    tabla = leer_delta(spark, DELTA_PRECIOS)
    print(f"Con mergeSchema se acepta. Columnas: {tabla.columns}")
    print(f"Filas con Rango nulo (las antiguas): {tabla.filter(F.col('Rango').isNull()).count()}")
    print(f"Ojo: append no comprueba la clave, así que esas {n_nuevas} filas quedan duplicadas "
          "(MERGE lo evitaría).")

    spark.stop()


if __name__ == "__main__":
    main()
