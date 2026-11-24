"""Modelo para construir el esquema en estrella de la capa gold."""
from pyspark.sql import DataFrame, SparkSession, functions as F


class GoldDataModel:
    """Construye la tabla de hechos y las dimensiones de la capa gold."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def construir_dim_empresa(self, df_empresas: DataFrame) -> DataFrame:
        return df_empresas.select("Ticker", "Nombre", "Sector").dropDuplicates(["Ticker"]).orderBy("Ticker")

    def construir_dim_fecha(self, df_precios: DataFrame) -> DataFrame:
        return (
            df_precios.select("Date")
            .dropDuplicates()
            .withColumn("Anio", F.year("Date"))
            .withColumn("Trimestre", F.quarter("Date"))
            .withColumn("Mes", F.month("Date"))
            .withColumn("Dia_Semana", F.date_format("Date", "EEEE"))
            .withColumn("Dia_Semana_Num", F.weekday("Date") + 1)
            .orderBy("Date")
        )

    def construir_hecho_cotizacion(self, df_precios: DataFrame, df_sentimiento: DataFrame) -> DataFrame:
        sent = df_sentimiento.withColumnRenamed("Fecha", "Date")
        hecho = df_precios.join(sent, on=["Sector", "Date"], how="left")
        return (
            hecho
            .withColumn("Variacion_Intradia_Pct", (F.col("Close") - F.col("Open")) / F.col("Open") * 100.0)
            .withColumn("Rango_Dia_Pct", (F.col("High") - F.col("Low")) / F.col("Open") * 100.0)
            .select(
                "Date", "Ticker", "Sector", "Open", "High", "Low", "Close", "Volume",
                "Sentimiento", "Variacion_Intradia_Pct", "Rango_Dia_Pct",
            )
        )
