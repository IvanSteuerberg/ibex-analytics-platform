"""Controlador del Examen 3: orquesta Parte A y Parte C."""
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession, functions as F

from src.config.paths import (
    BRONZE_LECTURAS,
    BRONZE_SENSORES,
    BRONZE_ZONAS,
    CATALOGO_JSON,
    EXPORT_CLUSTERS,
    EXPORT_DIM_FECHA,
    EXPORT_DIM_SENSOR,
    EXPORT_DIM_ZONA,
    EXPORT_HECHO,
    FEATURES_SENSORES,
    GOLD_DIM_FECHA,
    GOLD_DIM_SENSOR,
    GOLD_DIM_ZONA,
    GOLD_HECHO,
    LECTURAS_Q1_CSV,
    LECTURAS_Q2_CSV,
    SILVER_LECTURAS,
    SILVER_SENSORES,
    SILVER_ZONAS,
    ZONAS_CSV,
)
from src.models.delta_lake import DeltaLakeModel
from src.models.gold_data import GoldDataModel
from src.models.ml_clustering import AutoClusteringMLModel, FEATURES_V1, FEATURES_V2
from src.models.sensor_data import SensorDataModel
from src.views.console_view import ConsoleView

EXP_V1 = "sensores_features_v1"
EXP_V2 = "sensores_features_v2"


class ExamController:
    """Orquesta todos los ejercicios ejecutables del Examen 3."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.lake = DeltaLakeModel(spark)
        self.sensor = SensorDataModel(spark)
        self.gold = GoldDataModel(spark)
        self.ml = AutoClusteringMLModel(spark)
        self.view = ConsoleView()

    def ejecutar_ej1a(self) -> None:
        df_q1 = self.sensor.leer_lecturas_csv(LECTURAS_Q1_CSV)
        df_sensores = self.sensor.leer_catalogo_json(CATALOGO_JSON)
        df_zonas = self.sensor.leer_zonas_csv(ZONAS_CSV)

        self.lake.escribir_delta(df_q1, BRONZE_LECTURAS, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(df_sensores, BRONZE_SENSORES, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(df_zonas, BRONZE_ZONAS, modo="overwrite", overwrite_schema=True)

        antes = self.lake.contar_filas_delta(BRONZE_LECTURAS)
        df_q2 = self.sensor.leer_lecturas_csv(LECTURAS_Q2_CSV)

        # Intento sin mergeSchema -> debe fallar por schema enforcement
        try:
            self.lake.escribir_delta(df_q2, BRONZE_LECTURAS, modo="append", merge_schema=False)
        except AnalysisException as e:
            self.view.mostrar_error(e)

        # Reintento con mergeSchema=True
        self.lake.escribir_delta(df_q2, BRONZE_LECTURAS, modo="append", merge_schema=True)
        despues = self.lake.contar_filas_delta(BRONZE_LECTURAS)

        self.view.mostrar_conteo("bronze/lecturas antes (Q1)", antes)
        self.view.mostrar_conteo("bronze/lecturas después (Q1+Q2 con mergeSchema)", despues)
        self.view.mostrar_esquema(self.lake.leer_delta(BRONZE_LECTURAS))
        self.view.mostrar_comentario_merge_schema()

    def ejecutar_ej1b(self) -> None:
        df_lecturas = self.lake.leer_delta(BRONZE_LECTURAS)
        df_sensores = self.lake.leer_delta(BRONZE_SENSORES)
        df_zonas = self.lake.leer_delta(BRONZE_ZONAS)

        # 1) Lecturas huérfanas (sensor_id no está en catálogo)
        huerfanas = self.sensor.anti_join_por_clave(df_lecturas, df_sensores, clave="sensor_id")
        resumen_huerfanos = huerfanas.groupBy("sensor_id").count().orderBy("sensor_id")
        self.view.mostrar_dataframe(resumen_huerfanos, n=10)

        # 2) Sensores en catálogo sin ninguna lectura
        sin_lecturas = self.sensor.anti_join_por_clave(df_sensores, df_lecturas, clave="sensor_id")
        self.view.mostrar_dataframe(sin_lecturas.select("sensor_id", "zona_id", "estado"), n=10)

        # 3) Limpieza en silver + corrección de huérfanos
        zonas_silver = self.sensor.limpiar_zonas(df_zonas)
        sensores_silver = self.sensor.limpiar_sensores_y_arreglar_huerfanos(df_sensores, df_lecturas)

        self.lake.escribir_delta(zonas_silver, SILVER_ZONAS, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(sensores_silver, SILVER_SENSORES, modo="overwrite", overwrite_schema=True)

        # Verificación: 0 lecturas huérfanas tras corregir silver/sensores
        restantes = self.sensor.anti_join_por_clave(df_lecturas, sensores_silver, clave="sensor_id").count()
        self.view.mostrar_conteo("Lecturas huérfanas tras corregir silver/sensores", restantes)
        self.view.mostrar_comentario_huerfanos()

    def ejecutar_ej1c(self) -> None:
        df_bronze = self.lake.leer_delta(BRONZE_LECTURAS)
        df_silver = self.sensor.limpiar_lecturas_y_ventanas(df_bronze)
        self.lake.escribir_delta(df_silver, SILVER_LECTURAS, modo="overwrite", overwrite_schema=True)

        self.view.mostrar_conteo("bronze/lecturas", df_bronze.count())
        self.view.mostrar_conteo("silver/lecturas", df_silver.count())

        muestra = (
            df_silver
            .filter(F.col("sensor_id") == "SENS-01")
            .orderBy("fecha")
            .select("fecha", "pm25", "pm25_anterior", "delta_pm25", "pm25_media_movil_7d", "rank_contaminacion_dia")
        )
        self.view.mostrar_dataframe(muestra, n=10)

    def ejecutar_ej1d(self) -> None:
        v_previa = self.lake.obtener_version(BRONZE_LECTURAS)
        antes = self.lake.contar_filas_delta(BRONZE_LECTURAS)

        # TRY_CAST garantiza compatibilidad con modo ANSI de Spark 4.0 ante cadenas vacías
        self.lake.borrar_filas(BRONZE_LECTURAS, "TRY_CAST(REPLACE(pm25, ',', '.') AS DOUBLE) > 40")
        despues = self.lake.contar_filas_delta(BRONZE_LECTURAS)

        self.view.mostrar_conteo("bronze/lecturas antes del borrado", antes)
        self.view.mostrar_conteo("bronze/lecturas después del borrado accidental", despues)
        self.view.mostrar_dataframe(self.lake.historial(BRONZE_LECTURAS), n=10)

        self.lake.restaurar_version(BRONZE_LECTURAS, v_previa)
        restaurado = self.lake.contar_filas_delta(BRONZE_LECTURAS)
        self.view.mostrar_conteo("bronze/lecturas tras RESTORE", restaurado)

    def ejecutar_ej1e(self) -> None:
        df_lecturas = self.lake.leer_delta(SILVER_LECTURAS)
        df_sensores = self.lake.leer_delta(SILVER_SENSORES)
        df_zonas = self.lake.leer_delta(SILVER_ZONAS)

        dim_fecha = self.gold.construir_dim_fecha_completa(df_lecturas)
        dim_sensor = self.gold.construir_dim_sensor(df_sensores)
        dim_zona = self.gold.construir_dim_zona(df_zonas)
        hecho = self.gold.construir_hecho_lectura(df_lecturas, df_sensores)

        self.lake.escribir_delta(dim_fecha, GOLD_DIM_FECHA, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(dim_sensor, GOLD_DIM_SENSOR, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(dim_zona, GOLD_DIM_ZONA, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(hecho, GOLD_HECHO, modo="overwrite", overwrite_schema=True)

        tablas = {
            "hecho_lectura": (GOLD_HECHO, EXPORT_HECHO),
            "dim_sensor": (GOLD_DIM_SENSOR, EXPORT_DIM_SENSOR),
            "dim_zona": (GOLD_DIM_ZONA, EXPORT_DIM_ZONA),
            "dim_fecha": (GOLD_DIM_FECHA, EXPORT_DIM_FECHA),
        }
        for nombre, (origen, destino) in tablas.items():
            self.lake.exportar_parquet(self.lake.leer_delta(origen), destino)
            self.view.mostrar_conteo(f"export/{nombre}", self.lake.leer_parquet(destino).count())

        # Comprobar continuidad de dim_fecha
        extremos = df_lecturas.agg(F.min("fecha").alias("min_f"), F.max("fecha").alias("max_f")).collect()[0]
        dias_esperados = (extremos["max_f"] - extremos["min_f"]).days + 1
        self.view.mostrar_verificacion_dim_fecha(dim_fecha.count(), dias_esperados)

    def ejecutar_ej1f(self) -> None:
        self.view.mostrar_comentario_temperatura_nula()

    def ejecutar_ej3a(self) -> None:
        df_hecho = self.lake.leer_delta(GOLD_HECHO)
        self.ml.guardar_version_features(df_hecho, FEATURES_SENSORES, FEATURES_V1, version=1, modo="overwrite")
        self.ml.guardar_version_features(df_hecho, FEATURES_SENSORES, FEATURES_V2, version=2, modo="append")

        df_fs = self.lake.leer_delta(FEATURES_SENSORES)
        self.view.mostrar_esquema(df_fs)
        self.view.mostrar_dataframe(df_fs.groupBy("version").count().orderBy("version"), n=5)

    def ejecutar_ej3b(self) -> None:
        df_v1 = self.ml.leer_version_features(FEATURES_SENSORES, version=1, feature_cols=FEATURES_V1)
        res_v1 = self.ml.buscar_con_hyperopt(df_v1, FEATURES_V1, feature_version=1, experimento=EXP_V1, max_evals=6)
        self.view.mostrar_mejor_hyperopt(res_v1)

        df_v2 = self.ml.leer_version_features(FEATURES_SENSORES, version=2, feature_cols=FEATURES_V2)
        res_v2 = self.ml.buscar_con_hyperopt(df_v2, FEATURES_V2, feature_version=2, experimento=EXP_V2, max_evals=6)
        self.view.mostrar_mejor_hyperopt(res_v2)

    def ejecutar_ej3c(self) -> dict:
        resultados = self.ml.consultar_todos_experimentos(prefijo="sensores_features_")
        return self.view.mostrar_comparativa_experimentos(resultados)

    def ejecutar_ej3d(self, mejor_global: dict) -> None:
        fv = mejor_global["feature_version"]
        cols = FEATURES_V1 if fv == 1 else FEATURES_V2
        df_feat = self.ml.leer_version_features(FEATURES_SENSORES, version=fv, feature_cols=cols)

        _, preds, _ = self.ml.entrenar_y_registrar(
            df_feat,
            algoritmo=mejor_global["algoritmo"],
            feature_cols=cols,
            feature_version=fv,
            k=mejor_global["k"],
            max_iter=mejor_global["maxIter"],
            experimento=mejor_global["experimento"],
            guardar_modelo=True,
        )

        df_hecho = self.lake.leer_delta(GOLD_HECHO)
        df_export = self.ml.preparar_export_clusters(preds, df_hecho, algoritmo=mejor_global["algoritmo"])
        self.lake.exportar_parquet(df_export, EXPORT_CLUSTERS)

        self.view.mostrar_dataframe(self.ml.perfilar_clusters(df_export), n=10)
        self.view.mostrar_conteo("export/predicciones_clusters", self.lake.leer_parquet(EXPORT_CLUSTERS).count())
