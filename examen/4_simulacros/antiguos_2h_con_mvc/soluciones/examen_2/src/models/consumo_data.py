"""Modelo de ingesta y limpieza para el consumo eléctrico de CCAA."""
from pyspark.sql import DataFrame, SparkSession, functions as F


class ConsumoDataModel:
    """Gestiona lectura cruda, unpivot, limpieza de fechas/decimales y normalización de CCAA."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def leer_consumo_ancho_csv(self, ruta: str) -> DataFrame:
        return self.spark.read.option("header", True).option("sep", ";").csv(ruta)

    def leer_ccaa_json(self, ruta: str) -> DataFrame:
        return self.spark.read.option("multiline", True).json(ruta)

    def limpiar_consumo_ancho(self, df_ancho: DataFrame) -> DataFrame:
        """Despivota el CSV ancho y limpia fechas en 2 formatos, comas decimales, N/A y duplicados."""
        cols_ccaa = [c for c in df_ancho.columns if c != "Fecha"]
        df_largo = df_ancho.unpivot(["Fecha"], cols_ccaa, "CCAA", "Consumo_MWh")

        # Parseo seguro de los dos formatos de fecha (compatible con modo ANSI de Spark 4.0)
        fecha_limpia = F.when(
            F.col("Fecha").contains("/"),
            F.to_date(F.trim(F.col("Fecha")), "dd/MM/yyyy"),
        ).otherwise(
            F.to_date(F.trim(F.col("Fecha")), "yyyy-MM-dd")
        )

        # Limpieza de comas decimales y valores no numéricos ("N/A", "")
        consumo_txt = F.regexp_replace(F.trim(F.col("Consumo_MWh")), ",", ".")
        consumo_val = F.when(
            (consumo_txt == "") | (F.upper(consumo_txt) == "N/A") | consumo_txt.isNull(),
            F.lit(None).cast("double"),
        ).otherwise(consumo_txt.cast("double"))

        return (
            df_largo
            .withColumn("Fecha", fecha_limpia)
            .withColumn("Consumo_MWh", consumo_val)
            .dropna(subset=["Fecha", "CCAA", "Consumo_MWh"])
            .dropDuplicates(["Fecha", "CCAA"])
        )

    def limpiar_ccaa(self, df_ccaa: DataFrame) -> DataFrame:
        """Normaliza los nombres inconsistentes del JSON para que coincidan con las columnas del CSV."""
        sin_tildes = F.translate(
            F.trim(F.col("nombre_ccaa")),
            "ÁÉÍÓÚáéíóúÑñ",
            "AEIOUaeiouNn",
        )
        base = F.initcap(sin_tildes)
        ccaa_norm = (
            F.when(base == "C. Valenciana", F.lit("Valencia"))
            .when(base == "Castilla Y Leon", F.lit("Castilla_y_Leon"))
            .when(base == "Pais Vasco", F.lit("Pais_Vasco"))
            .otherwise(base)
        )
        return (
            df_ccaa
            .withColumn("CCAA", ccaa_norm)
            .select(
                "CCAA",
                "codigo_ccaa",
                "zona",
                F.col("poblacion_miles").cast("double").alias("poblacion_miles"),
                F.col("capacidad_renovable_mw").cast("double").alias("capacidad_renovable_mw"),
            )
            .dropDuplicates(["CCAA"])
            .orderBy("CCAA")
        )

    def detectar_sin_cruce(self, df_consumo: DataFrame, df_ccaa: DataFrame) -> DataFrame:
        return df_consumo.join(df_ccaa.select("CCAA"), on="CCAA", how="left_anti")
