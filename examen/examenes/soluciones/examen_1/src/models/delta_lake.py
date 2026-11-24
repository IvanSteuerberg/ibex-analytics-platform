"""Modelo genérico para operaciones sobre Parquet y Delta Lake."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


class DeltaLakeModel:
    """Encapsula lectura, escritura, conversión, borrado y time travel en el data lake."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def escribir_parquet(self, df: DataFrame, ruta: str, modo: str = "overwrite") -> None:
        df.write.mode(modo).parquet(ruta)

    def leer_parquet(self, ruta: str) -> DataFrame:
        return self.spark.read.parquet(ruta)

    def exportar_parquet(self, df: DataFrame, ruta: str) -> None:
        """Exporta en un único fichero Parquet (coalesce(1)) para facilitar la carga en Power BI."""
        df.coalesce(1).write.mode("overwrite").parquet(ruta)

    def convertir_a_delta(self, ruta: str) -> None:
        """Convierte una carpeta Parquet existente en tabla Delta sin reescribir los datos."""
        DeltaTable.convertToDelta(self.spark, f"parquet.`{ruta}`")

    def escribir_delta(
        self,
        df: DataFrame,
        ruta: str,
        modo: str = "overwrite",
        merge_schema: bool = False,
        overwrite_schema: bool = False,
    ) -> None:
        escritor = df.write.format("delta").mode(modo)
        if merge_schema:
            escritor = escritor.option("mergeSchema", "true")
        elif overwrite_schema:
            escritor = escritor.option("overwriteSchema", "true")
        escritor.save(ruta)

    def leer_delta(self, ruta: str, version: int | None = None) -> DataFrame:
        lector = self.spark.read.format("delta")
        if version is not None:
            lector = lector.option("versionAsOf", version)
        return lector.load(ruta)

    def contar_filas_delta(self, ruta: str) -> int:
        return self.leer_delta(ruta).count()

    def obtener_version(self, ruta: str) -> int:
        return DeltaTable.forPath(self.spark, ruta).history(1).select("version").collect()[0]["version"]

    def historial(self, ruta: str) -> DataFrame:
        return DeltaTable.forPath(self.spark, ruta).history().select("version", "timestamp", "operation")

    def borrar_filas(self, ruta: str, condicion: str) -> None:
        DeltaTable.forPath(self.spark, ruta).delete(condicion)

    def restaurar_version(self, ruta: str, version: int) -> None:
        DeltaTable.forPath(self.spark, ruta).restoreToVersion(version)
