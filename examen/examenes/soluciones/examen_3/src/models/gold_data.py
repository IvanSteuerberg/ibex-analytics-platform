"""Modelo para construir el esquema en estrella completo de la capa gold (Examen 3)."""
from pyspark.sql import DataFrame, SparkSession, functions as F


class GoldDataModel:
    """Construye hecho_lectura, dim_sensor, dim_zona y dim_fecha continua sin huecos."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def construir_dim_fecha_completa(self, df_lecturas: DataFrame) -> DataFrame:
        """Genera una tabla de calendario continua (sin huecos) entre min(fecha) y max(fecha)."""
        rango = df_lecturas.agg(F.min("fecha").alias("min_f"), F.max("fecha").alias("max_f"))
        return (
            rango
            .select(F.explode(F.sequence("min_f", "max_f", F.expr("INTERVAL 1 DAY"))).alias("fecha"))
            .withColumn("anio", F.year("fecha"))
            .withColumn("trimestre", F.quarter("fecha"))
            .withColumn("mes", F.month("fecha"))
            .withColumn("nombre_mes", F.date_format("fecha", "MMMM"))
            .withColumn("semana_anio", F.weekofyear("fecha"))
            .withColumn("dia_semana", F.date_format("fecha", "EEEE"))
            .withColumn("dia_semana_num", F.weekday("fecha") + 1)
            .withColumn("es_fin_semana", F.col("dia_semana_num") >= 6)
            .withColumn("anio_mes", F.date_format("fecha", "yyyy-MM"))
            .orderBy("fecha")
        )

    def construir_dim_sensor(self, df_sensores: DataFrame) -> DataFrame:
        return df_sensores.select("sensor_id", "modelo", "zona_id", "anio_instalacion", "estado").dropDuplicates(["sensor_id"])

    def construir_dim_zona(self, df_zonas: DataFrame) -> DataFrame:
        return df_zonas.select("zona_id", "nombre_zona", "tipo_zona", "superficie_km2", "poblacion").dropDuplicates(["zona_id"])

    def construir_hecho_lectura(self, df_lecturas: DataFrame, df_sensores: DataFrame) -> DataFrame:
        return (
            df_lecturas
            .join(df_sensores.select("sensor_id", "zona_id"), on="sensor_id", how="left")
            .select(
                "fecha",
                "sensor_id",
                "zona_id",
                "pm25",
                "no2",
                "ruido_db",
                "flujo_vehiculos",
                "temperatura_c",
                "pm25_anterior",
                "delta_pm25",
                "pm25_media_movil_7d",
                "rank_contaminacion_dia",
            )
        )
