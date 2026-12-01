"""BLOQUE 3 - Power BI (Práctica 2): valores de referencia.

El bloque 3 se hace en Power BI, no en Python. Este script calcula con Spark los mismos números
que deberían salir en las tarjetas y gráficos, para comprobar el informe.
"""
from pyspark.sql import functions as F

from comun import DIM_EMPRESA_PARQUET, HECHOS_PARQUET, get_spark


def main():
    spark = get_spark()
    hechos = spark.read.parquet(HECHOS_PARQUET)
    dim_empresa = spark.read.parquet(DIM_EMPRESA_PARQUET)

    print("Ej3-b: tarjetas (sin filtros)")
    hechos.agg(
        F.countDistinct("Ticker").alias("Num_Empresas"),
        F.round(F.avg("Retorno_Diario_Pct"), 4).alias("Retorno_Medio_Pct"),
        F.round(F.stddev_pop("Retorno_Diario_Pct"), 4).alias("Volatilidad_STDEV_P"),
    ).show()

    print("Ej3-c: días por Tipo_Dia (umbral ±1 % sobre Variacion_Intradia_Pct)")
    tipo = (F.when(F.col("Variacion_Intradia_Pct") > 1, "Alcista")
             .when(F.col("Variacion_Intradia_Pct") < -1, "Bajista")
             .otherwise("Lateral"))
    hechos.withColumn("Tipo_Dia", tipo).groupBy("Tipo_Dia").count().orderBy("Tipo_Dia").show()

    print("Ej3-d (1): retorno medio por sector (relación por Ticker con dim_empresa)")
    (hechos.drop("Sector").join(dim_empresa.select("Ticker", "Sector"), on="Ticker")
        .groupBy("Sector")
        .agg(F.round(F.avg("Retorno_Diario_Pct"), 4).alias("Retorno_Medio_Pct"))
        .orderBy(F.desc("Retorno_Medio_Pct"))
        .show(truncate=False))

    print("Ej3-d (2): sentimiento medio vs retorno medio por empresa (dispersión), 5 primeras")
    por_empresa = (hechos.groupBy("Ticker")
                   .agg(F.round(F.avg("Sentimiento"), 2).alias("Sentimiento_Medio"),
                        F.round(F.avg("Retorno_Diario_Pct"), 4).alias("Retorno_Medio_Pct")))
    por_empresa.orderBy("Ticker").show(5)
    print(f"Correlación entre ambas medias (36 empresas): "
          f"{por_empresa.stat.corr('Sentimiento_Medio', 'Retorno_Medio_Pct'):.3f}")
    print(f"Correlación diaria Sentimiento-Retorno (todas las filas): "
          f"{hechos.dropna(subset=['Sentimiento', 'Retorno_Diario_Pct']).stat.corr('Sentimiento', 'Retorno_Diario_Pct'):.3f}")

    spark.stop()


if __name__ == "__main__":
    main()
