"""Modelo para construir el esquema en estrella de la capa gold (Examen 2)."""
from pyspark.sql import DataFrame, SparkSession, functions as F


class GoldDataModel:
    """Construye hecho_consumo, dim_ccaa y dim_fecha."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def construir_dim_ccaa(self, df_ccaa: DataFrame) -> DataFrame:
        return df_ccaa.select(
            "CCAA", "codigo_ccaa", "zona", "poblacion_miles", "capacidad_renovable_mw"
        ).dropDuplicates(["CCAA"])

    def construir_dim_fecha(self, df_consumo: DataFrame) -> DataFrame:
        return (
            df_consumo.select("Fecha")
            .dropDuplicates()
            .withColumn("Anio", F.year("Fecha"))
            .withColumn("Trimestre", F.quarter("Fecha"))
            .withColumn("Mes", F.month("Fecha"))
            .withColumn("Nombre_Mes", F.date_format("Fecha", "MMMM"))
            .withColumn("Dia_Semana", F.date_format("Fecha", "EEEE"))
            .withColumn("Dia_Semana_Num", F.weekday("Fecha") + 1)  # 1=lunes ... 7=domingo
            .withColumn("Es_Fin_Semana", F.col("Dia_Semana_Num") >= 6)
            .orderBy("Fecha")
        )

    def construir_hecho_consumo(self, df_consumo: DataFrame, df_ccaa: DataFrame) -> DataFrame:
        return (
            df_consumo.join(
                df_ccaa.select("CCAA", "poblacion_miles", "capacidad_renovable_mw"),
                on="CCAA",
                how="left",
            )
            .withColumn("Consumo_Por_Habitante_kWh", F.col("Consumo_MWh") / F.col("poblacion_miles"))
            .withColumn("Ratio_Consumo_Renovable", F.col("Consumo_MWh") / F.col("capacidad_renovable_mw"))
            .select(
                "Fecha",
                "CCAA",
                "Consumo_MWh",
                "Consumo_Por_Habitante_kWh",
                "Ratio_Consumo_Renovable",
            )
        )
