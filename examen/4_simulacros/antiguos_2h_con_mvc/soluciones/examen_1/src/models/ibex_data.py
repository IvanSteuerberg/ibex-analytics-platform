"""Modelo de ingesta y limpieza para precios, sentimiento y empresas del IBEX."""
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DateType, DoubleType, LongType, StringType, StructField, StructType


class IbexDataModel:
    """Gestiona la lectura cruda y la limpieza a capa silver."""

    ESQUEMA_PRECIOS = StructType([
        StructField("Date", DateType(), False),
        StructField("Ticker", StringType(), False),
        StructField("Sector", StringType(), False),
        StructField("Open", DoubleType(), False),
        StructField("High", DoubleType(), False),
        StructField("Low", DoubleType(), False),
        StructField("Close", DoubleType(), False),
        StructField("Volume", LongType(), True),
    ])

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def leer_precios_csv(self, ruta: str) -> DataFrame:
        """Lee el CSV de precios aplicando esquema explícito."""
        return (
            self.spark.read
            .option("header", True)
            .option("sep", ";")
            .option("dateFormat", "yyyy-MM-dd")
            .schema(self.ESQUEMA_PRECIOS)
            .csv(ruta)
        )

    def leer_sentimiento_csv(self, ruta: str) -> DataFrame:
        """Lee el CSV de sentimiento en crudo (todas las columnas llegan como string)."""
        return self.spark.read.option("header", True).option("sep", ";").csv(ruta)

    def leer_companies_json(self, ruta: str) -> DataFrame:
        """Lee el catálogo de empresas desde JSON multilínea."""
        return self.spark.read.option("multiline", True).json(ruta)

    def limpiar_sentimiento(self, df: DataFrame) -> DataFrame:
        """Normaliza sector, tipa fecha y sentimiento, elimina nulos y duplicados."""
        return (
            df.withColumn("Sector", F.initcap(F.trim(F.col("Sector"))))
            .withColumn("Fecha", F.to_date(F.col("Fecha"), "yyyy-MM-dd"))
            .withColumn("Sentimiento", F.regexp_replace(F.col("Sentimiento"), ",", ".").cast("double"))
            .dropna(subset=["Fecha", "Sector", "Sentimiento"])
            .dropDuplicates(["Fecha", "Sector"])
        )

    def limpiar_precios(self, df: DataFrame) -> DataFrame:
        """Elimina nulos en columnas obligatorias (conservando Volume nulo) y duplicados."""
        return (
            df.dropna(subset=["Date", "Ticker", "Sector", "Open", "High", "Low", "Close"])
            .dropDuplicates(["Ticker", "Date"])
        )

    def construir_empresas_silver(self, df_companies: DataFrame, df_precios_silver: DataFrame) -> DataFrame:
        """Cruza el JSON de nombres oficiales con los tickers y sectores presentes en precios."""
        nombres = df_companies.select(
            F.col("ticker").alias("Ticker"),
            F.col("name").alias("Nombre"),
        ).dropDuplicates(["Ticker"])
        sectores = df_precios_silver.select("Ticker", "Sector").dropDuplicates(["Ticker"])
        return sectores.join(nombres, on="Ticker", how="left").select("Ticker", "Nombre", "Sector")
