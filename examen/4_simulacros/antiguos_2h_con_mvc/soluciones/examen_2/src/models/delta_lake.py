"""Modelo genérico para operaciones Delta Lake y Parquet."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


class DeltaLakeModel:
    """Encapsula lectura, escritura, MERGE upsert, DELETE, time travel y export."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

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

    def merge_upsert(self, nuevos: DataFrame, ruta: str, claves: list[str]) -> None:
        """MERGE que actualiza filas coincidentes e inserta las nuevas (upsert idempotente)."""
        condicion = " AND ".join(f"d.{c} = n.{c}" for c in claves)
        destino = DeltaTable.forPath(self.spark, ruta)
        (
            destino.alias("d")
            .merge(nuevos.alias("n"), condicion)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def borrar_filas(self, ruta: str, condicion: str) -> None:
        DeltaTable.forPath(self.spark, ruta).delete(condicion)

    def obtener_version(self, ruta: str) -> int:
        return DeltaTable.forPath(self.spark, ruta).history(1).select("version").collect()[0]["version"]

    def historial(self, ruta: str) -> DataFrame:
        return DeltaTable.forPath(self.spark, ruta).history().select("version", "timestamp", "operation")

    def restaurar_version(self, ruta: str, version: int) -> None:
        DeltaTable.forPath(self.spark, ruta).restoreToVersion(version)

    def contar_filas_delta(self, ruta: str) -> int:
        return self.leer_delta(ruta).count()

    def exportar_parquet(self, df: DataFrame, ruta: str) -> None:
        df.coalesce(1).write.mode("overwrite").parquet(ruta)

    def leer_parquet(self, ruta: str) -> DataFrame:
        return self.spark.read.parquet(ruta)
