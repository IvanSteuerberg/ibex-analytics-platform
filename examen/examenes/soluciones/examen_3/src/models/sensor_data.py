"""Modelo de ingesta, auditoría de integridad (anti-joins), limpieza y funciones ventana."""
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


class SensorDataModel:
    """Gestiona las 3 fuentes del dominio IoT urbano y su paso a capa silver."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def leer_lecturas_csv(self, ruta: str) -> DataFrame:
        return self.spark.read.option("header", True).option("sep", ",").csv(ruta)

    def leer_catalogo_json(self, ruta: str) -> DataFrame:
        return self.spark.read.option("multiline", True).json(ruta)

    def leer_zonas_csv(self, ruta: str) -> DataFrame:
        return self.spark.read.option("header", True).option("sep", ";").csv(ruta)

    # --- Anti-joins reutilizables ---

    def anti_join_por_clave(self, df_izq: DataFrame, df_der: DataFrame, clave: str) -> DataFrame:
        return df_izq.join(df_der.select(clave).dropDuplicates(), on=clave, how="left_anti")

    # --- Limpieza de dimensiones (con corrección de huérfanos) ---

    def limpiar_zonas(self, df_zonas: DataFrame) -> DataFrame:
        limpias = (
            df_zonas
            .withColumn("zona_id", F.upper(F.trim(F.col("zona_id"))))
            .withColumn("nombre_zona", F.trim(F.col("nombre_zona")))
            .withColumn("tipo_zona", F.trim(F.col("tipo_zona")))
            .withColumn("superficie_km2", F.col("superficie_km2").cast("double"))
            .withColumn("poblacion", F.col("poblacion").cast("int"))
            .dropDuplicates(["zona_id"])
        )
        esquema = StructType([
            StructField("zona_id", StringType(), False),
            StructField("nombre_zona", StringType(), False),
            StructField("tipo_zona", StringType(), False),
            StructField("superficie_km2", DoubleType(), True),
            StructField("poblacion", IntegerType(), True),
        ])
        fila_desc = self.spark.createDataFrame(
            [("Z00", "Zona Desconocida", "Desconocida", 0.0, 0)],
            schema=esquema,
        )
        return limpias.unionByName(fila_desc).dropDuplicates(["zona_id"]).orderBy("zona_id")

    def limpiar_sensores_y_arreglar_huerfanos(
        self,
        df_sensores: DataFrame,
        df_lecturas: DataFrame,
    ) -> DataFrame:
        base = (
            df_sensores
            .withColumn("sensor_id", F.upper(F.trim(F.col("sensor_id"))))
            .withColumn("zona_id", F.upper(F.trim(F.col("zona_id"))))
            .withColumn("anio_instalacion", F.col("anio_instalacion").cast("int"))
            .select("sensor_id", "modelo", "zona_id", "anio_instalacion", "estado")
            .dropDuplicates(["sensor_id"])
        )
        huerfanos = (
            self.anti_join_por_clave(
                df_lecturas.select(F.upper(F.trim(F.col("sensor_id"))).alias("sensor_id")).dropDuplicates(),
                base,
                clave="sensor_id",
            )
            .withColumn("modelo", F.lit("Desconocido"))
            .withColumn("zona_id", F.lit("Z00"))
            .withColumn("anio_instalacion", F.lit(None).cast("int"))
            .withColumn("estado", F.lit("No registrado"))
        )
        return base.unionByName(huerfanos).dropDuplicates(["sensor_id"]).orderBy("sensor_id")

    # --- Limpieza de lecturas + funciones ventana ---

    @staticmethod
    def _a_double_seguro(nombre_col: str) -> F.Column:
        limpio = F.regexp_replace(F.trim(F.col(nombre_col)), ",", ".")
        return F.when((limpio == "") | limpio.isNull(), F.lit(None).cast("double")).otherwise(limpio.cast("double"))

    @staticmethod
    def _a_int_seguro(nombre_col: str) -> F.Column:
        limpio = F.trim(F.col(nombre_col))
        return F.when((limpio == "") | limpio.isNull(), F.lit(None).cast("int")).otherwise(limpio.cast("int"))

    def limpiar_lecturas_y_ventanas(self, df_lecturas: DataFrame) -> DataFrame:
        df = (
            df_lecturas
            .withColumn("fecha", F.to_date(F.trim(F.col("fecha")), "yyyy-MM-dd"))
            .withColumn("sensor_id", F.upper(F.trim(F.col("sensor_id"))))
            .withColumn("pm25", self._a_double_seguro("pm25"))
            .withColumn("no2", self._a_double_seguro("no2"))
            .withColumn("ruido_db", self._a_double_seguro("ruido_db"))
            .withColumn("flujo_vehiculos", self._a_int_seguro("flujo_vehiculos"))
            .withColumn("temperatura_c", self._a_double_seguro("temperatura_c"))
            .dropna(subset=["fecha", "sensor_id", "pm25", "no2", "ruido_db", "flujo_vehiculos"])
            .filter(
                (F.col("pm25") >= 0)
                & (F.col("no2") >= 0)
                & (F.col("ruido_db") >= 0)
                & (F.col("flujo_vehiculos") >= 0)
            )
            .dropDuplicates(["fecha", "sensor_id"])
        )

        w_sensor = Window.partitionBy("sensor_id").orderBy("fecha")
        w_7d = w_sensor.rowsBetween(-6, 0)
        w_dia = Window.partitionBy("fecha").orderBy(F.desc("pm25"))

        return (
            df
            .withColumn("pm25_anterior", F.lag("pm25").over(w_sensor))
            .withColumn("delta_pm25", F.round(F.col("pm25") - F.col("pm25_anterior"), 2))
            .withColumn("pm25_media_movil_7d", F.round(F.avg("pm25").over(w_7d), 2))
            .withColumn("rank_contaminacion_dia", F.dense_rank().over(w_dia))
        )
