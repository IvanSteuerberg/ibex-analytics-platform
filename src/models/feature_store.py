"""Feature store local sobre Delta Lake para versionar las características de entrenamiento."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.models.delta_lake import DeltaLakeModel


class FeatureStoreModel:
    """Feature store hecho a mano: tabla Delta con (Ticker, Date, features, version)."""

    def __init__(self, spark: SparkSession, ruta: str):
        """Inicializa el Feature Store apuntando a una tabla Delta concreta.

        Parámetros:
            spark (SparkSession): sesión de Spark activa.
            ruta (str): ruta POSIX de la tabla Delta de features, p. ej. ``FEATURES_PATH``.
        """
        # Guardamos la sesión de Spark y la ruta de almacenamiento en el data lake
        self.spark = spark
        self.ruta = ruta
        # Reutilizamos DeltaLakeModel para las lecturas sobre la tabla Delta
        self.lake = DeltaLakeModel(spark)

    def guardar_version(self, df_features: DataFrame, version: int):
        """Guarda un conjunto de features etiquetado con su número de versión de forma idempotente.

        Si la versión ya existe, ``replaceWhere`` sustituye únicamente las filas de esa versión
        sin borrar otras versiones guardadas en la misma tabla Delta.

        Parámetros:
            df_features (DataFrame): DataFrame con claves y columnas de características.
            version (int): identificador numérico de la versión, p. ej. ``1``.
        """
        # Añadimos la columna explícita "version" con el literal entero de la versión
        df = df_features.withColumn("version", F.lit(version))
        # mode("overwrite") + replaceWhere reemplaza solo las filas que cumplen version = <version>
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"version = {version}")
            .save(self.ruta)
        )

    def leer_version(self, version: int) -> DataFrame:
        """Recupera exactamente las filas almacenadas bajo una versión concreta del Feature Store.

        Parámetros:
            version (int): versión a leer, p. ej. ``1``.

        Devuelve:
            DataFrame: filas correspondientes a esa versión ordenadas por ``Date``.
        """
        # Leemos la tabla Delta, filtramos por la versión pedida y ordenamos por fecha para determinismo
        return (
            self.lake.leer_delta(self.ruta)
            .filter(F.col("version") == version)
            .orderBy("Date")
        )

    def versiones_disponibles(self) -> list:
        """Lista los números de versión registrados actualmente en el Feature Store.

        Devuelve:
            list[int]: lista ordenada ascendentemente de versiones disponibles.
        """
        # Consultamos los valores distintos de la columna version en la tabla Delta
        filas = self.lake.leer_delta(self.ruta).select("version").distinct().orderBy("version").collect()
        return [f["version"] for f in filas]
