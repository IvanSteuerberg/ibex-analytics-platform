"""BLOQUE 1 - Operaciones básicas con Spark (Práctica 0).

Entrada: data/export/gold/hecho_cotizacion (Parquet).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from comun import HECHOS_PARQUET, get_spark


# ======================= Funciones (modelo) =======================

def cargar_precios(spark) -> DataFrame:
    return spark.read.parquet(HECHOS_PARQUET)


def preparar_precios(df: DataFrame) -> DataFrame:
    """Columnas de precio, Date -> Fecha y Ticker sin el sufijo .MC."""
    return (df.select("Ticker", "Date", "Open", "High", "Low", "Close", "Volume")
            .withColumnRenamed("Date", "Fecha")
            .withColumn("Ticker", F.regexp_replace(F.col("Ticker"), r"\.MC$", "")))


def resumen_periodo(df: DataFrame):
    """Devuelve una fila con filas, empresas, fecha inicial, fecha final y días distintos."""
    return df.agg(
        F.count("*").alias("Filas"),
        F.countDistinct("Ticker").alias("Empresas"),
        F.min("Fecha").alias("Fecha_inicial"),
        F.max("Fecha").alias("Fecha_final"),
        F.countDistinct("Fecha").alias("Dias"),
    ).collect()[0]


def estadisticas_anuales(df: DataFrame, anio: int) -> DataFrame:
    return (df.filter(F.year("Fecha") == anio)
            .groupBy("Ticker")
            .agg(F.round(F.avg("Close"), 2).alias("Media"),
                 F.round(F.max("Close"), 2).alias("Max"),
                 F.round(F.min("Close"), 2).alias("Min"))
            .orderBy(F.desc("Media")))


def anadir_tipo_dia(df: DataFrame, umbral_pct: float = 1.0) -> DataFrame:
    """Alcista si cierra más de un umbral% por encima de la apertura, Bajista si por debajo, si no Lateral."""
    variacion = (F.col("Close") - F.col("Open")) / F.col("Open") * 100
    return df.withColumn(
        "Tipo_Dia",
        F.when(variacion > umbral_pct, "Alcista")
         .when(variacion < -umbral_pct, "Bajista")
         .otherwise("Lateral"))


def anadir_variacion_diaria(df: DataFrame) -> DataFrame:
    """Variación % del cierre respecto al día anterior DE LA MISMA EMPRESA (lag sobre ventana por Ticker)."""
    ventana = Window.partitionBy("Ticker").orderBy("Fecha")
    return (df.withColumn("Close_Anterior", F.lag("Close").over(ventana))
              .withColumn("Variacion_Pct",
                          F.round((F.col("Close") - F.col("Close_Anterior")) / F.col("Close_Anterior") * 100, 2)))


def anadir_cuartil(df: DataFrame, ticker: str):
    """Calcula los cuartiles del Close de una empresa y etiqueta cada día de esa empresa con q1..q4.
    Devuelve (DataFrame de esa empresa con la columna nueva, (q1, q2, q3))."""
    df_emp = df.filter(F.col("Ticker") == ticker)
    q1, q2, q3 = df_emp.approxQuantile("Close", [0.25, 0.5, 0.75], 0.01)
    return df_emp.withColumn(
        f"Cuartil_{ticker}",
        F.when(F.col("Close") <= q1, "q1")
         .when(F.col("Close") <= q2, "q2")
         .when(F.col("Close") <= q3, "q3")
         .otherwise("q4")), (q1, q2, q3)


# ======================= Ejercicios =======================

def main():
    spark = get_spark()

    # Ej1-a
    print("Ej1-a")
    df_raw = cargar_precios(spark)
    df_raw.printSchema()
    df = preparar_precios(df_raw)
    df.show(5)

    # Ej1-b
    print("Ej1-b")
    r = resumen_periodo(df)
    print(f"Filas: {r['Filas']} | Empresas: {r['Empresas']} | "
          f"Periodo: {r['Fecha_inicial']} -> {r['Fecha_final']} | Días con datos: {r['Dias']}")
    print(f"Filas con Volume nulo: {df.filter(F.col('Volume').isNull()).count()}")

    # Ej1-c
    print("Ej1-c")
    stats = estadisticas_anuales(df, 2025)
    stats.show(5)
    stats.explain()
    print("Hay shuffle: el plan contiene 'Exchange hashpartitioning(Ticker)' por el groupBy "
          "y 'Exchange rangepartitioning' por el orderBy. Filtrar 2025 antes de agrupar reduce lo que viaja.")

    # Ej1-d
    print("Ej1-d")
    df = anadir_tipo_dia(df)
    df.filter(F.col("Ticker") == "BBVA").groupBy("Tipo_Dia").count().orderBy("Tipo_Dia").show()

    # Ej1-e
    print("Ej1-e")
    df = anadir_variacion_diaria(df)
    (df.filter(F.col("Variacion_Pct").isNotNull())
       .orderBy(F.desc("Variacion_Pct"))
       .select("Ticker", "Fecha", "Close_Anterior", "Close", "Variacion_Pct")
       .show(5))
    print("Sin partitionBy('Ticker') el lag compararía el primer día de una empresa con el último de otra.")

    # Ej1-f (opcional)
    print("Ej1-f")
    df_san, (q1, q2, q3) = anadir_cuartil(df, "SAN")
    print(f"Cuartiles Close SAN: q1={q1:.3f} q2={q2:.3f} q3={q3:.3f}")
    df_san.groupBy("Cuartil_SAN").count().orderBy("Cuartil_SAN").show()

    spark.stop()


if __name__ == "__main__":
    main()
