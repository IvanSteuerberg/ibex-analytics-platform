"""Controlador del Examen 1: orquesta modelos y vista para cada ejercicio."""
from pyspark.sql import SparkSession

from src.config.paths import (
    BRONZE_PRECIOS,
    BRONZE_SENTIMIENTO,
    COMPANIES_JSON_PATH,
    EXPORT_DIM_EMPRESA,
    EXPORT_DIM_FECHA,
    EXPORT_HECHO,
    FEATURES_BBVA,
    GOLD_DIM_EMPRESA,
    GOLD_DIM_FECHA,
    GOLD_HECHO,
    PRECIOS_CSV_PATH,
    SENTIMIENTO_CSV_PATH,
    SILVER_EMPRESAS,
    SILVER_PRECIOS,
    SILVER_SENTIMIENTO,
)
from src.models.delta_lake import DeltaLakeModel
from src.models.gold_data import GoldDataModel
from src.models.ibex_data import IbexDataModel
from src.models.ml_kmeans import KMeansMLModel
from src.views.console_view import ConsoleView

EXP_BASE = "kmeans_bbva_base"
EXP_HYPEROPT = "kmeans_bbva_hyperopt"


class ExamController:
    """Orquesta la ejecución secuencial de las Partes A y C del Examen 1."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.lake = DeltaLakeModel(spark)
        self.ibex = IbexDataModel(spark)
        self.gold = GoldDataModel(spark)
        self.ml = KMeansMLModel(spark)
        self.view = ConsoleView()

    def ejecutar_ej1a(self) -> None:
        df_precios = self.ibex.leer_precios_csv(PRECIOS_CSV_PATH)
        self.lake.escribir_parquet(df_precios, BRONZE_PRECIOS, modo="overwrite")

        df_sent = self.ibex.leer_sentimiento_csv(SENTIMIENTO_CSV_PATH)
        self.lake.escribir_parquet(df_sent, BRONZE_SENTIMIENTO, modo="overwrite")

        self.view.mostrar_esquema(df_precios)
        self.view.mostrar_conteo("bronze/precios", df_precios.count())
        self.view.mostrar_esquema(df_sent)
        self.view.mostrar_conteo("bronze/sentimiento", df_sent.count())
        self.view.mostrar_comentario_ej1a()

    def ejecutar_ej1b(self) -> None:
        for ruta in (BRONZE_PRECIOS, BRONZE_SENTIMIENTO):
            self.lake.convertir_a_delta(ruta)
            self.view.mostrar_dataframe(self.lake.historial(ruta), n=10)
        self.view.mostrar_comentario_ej1b()

    def ejecutar_ej1c(self) -> None:
        df_sent_bronze = self.lake.leer_delta(BRONZE_SENTIMIENTO)
        df_sent_silver = self.ibex.limpiar_sentimiento(df_sent_bronze)
        self.lake.escribir_delta(df_sent_silver, SILVER_SENTIMIENTO, modo="overwrite", overwrite_schema=True)

        df_precios_bronze = self.lake.leer_delta(BRONZE_PRECIOS)
        df_precios_silver = self.ibex.limpiar_precios(df_precios_bronze)
        self.lake.escribir_delta(df_precios_silver, SILVER_PRECIOS, modo="overwrite", overwrite_schema=True)

        df_companies = self.ibex.leer_companies_json(COMPANIES_JSON_PATH)
        df_empresas_silver = self.ibex.construir_empresas_silver(df_companies, df_precios_silver)
        self.lake.escribir_delta(df_empresas_silver, SILVER_EMPRESAS, modo="overwrite", overwrite_schema=True)

        self.view.mostrar_bronze_vs_silver("precios", df_precios_bronze.count(), df_precios_silver.count())
        self.view.mostrar_bronze_vs_silver("sentimiento", df_sent_bronze.count(), df_sent_silver.count())
        self.view.mostrar_dataframe(df_empresas_silver, n=5)

    def ejecutar_ej1d(self) -> None:
        df_precios = self.lake.leer_delta(SILVER_PRECIOS)
        df_sent = self.lake.leer_delta(SILVER_SENTIMIENTO)
        df_empresas = self.lake.leer_delta(SILVER_EMPRESAS)

        hecho = self.gold.construir_hecho_cotizacion(df_precios, df_sent)
        dim_empresa = self.gold.construir_dim_empresa(df_empresas)
        dim_fecha = self.gold.construir_dim_fecha(df_precios)

        self.lake.escribir_delta(hecho, GOLD_HECHO, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(dim_empresa, GOLD_DIM_EMPRESA, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(dim_fecha, GOLD_DIM_FECHA, modo="overwrite", overwrite_schema=True)

        self.view.mostrar_esquema(hecho)
        self.view.mostrar_dataframe(hecho, n=5, truncar=True)
        self.view.mostrar_conteo("gold/hecho_cotizacion", hecho.count())
        self.view.mostrar_conteo("gold/dim_empresa", dim_empresa.count())
        self.view.mostrar_conteo("gold/dim_fecha", dim_fecha.count())

    def ejecutar_ej1e(self) -> None:
        tablas = {
            "hecho_cotizacion": (GOLD_HECHO, EXPORT_HECHO),
            "dim_empresa": (GOLD_DIM_EMPRESA, EXPORT_DIM_EMPRESA),
            "dim_fecha": (GOLD_DIM_FECHA, EXPORT_DIM_FECHA),
        }
        for nombre, (origen, destino) in tablas.items():
            self.lake.exportar_parquet(self.lake.leer_delta(origen), destino)
            self.view.mostrar_conteo(f"export/{nombre}", self.lake.leer_parquet(destino).count())
        self.view.mostrar_comentario_ej1e()

    def ejecutar_ej1f(self) -> None:
        version_previa = self.lake.obtener_version(BRONZE_PRECIOS)
        antes = self.lake.contar_filas_delta(BRONZE_PRECIOS)
        self.lake.borrar_filas(BRONZE_PRECIOS, "Ticker = 'REP.MC'")
        despues = self.lake.contar_filas_delta(BRONZE_PRECIOS)
        self.view.mostrar_antes_despues(antes, despues)

        filas_v_previa = self.lake.leer_delta(BRONZE_PRECIOS, version=version_previa).count()
        self.view.mostrar_conteo(f"Lectura versionAsOf={version_previa}", filas_v_previa)

        self.lake.restaurar_version(BRONZE_PRECIOS, version_previa)
        self.view.mostrar_dataframe(self.lake.historial(BRONZE_PRECIOS), n=10)
        self.view.mostrar_conteo("Filas tras RESTORE", self.lake.contar_filas_delta(BRONZE_PRECIOS))

    def ejecutar_ej3a(self) -> None:
        df_bbva = self.ml.preparar_datos_ticker(self.lake.leer_delta(GOLD_HECHO), "BBVA.MC")
        _, preds, sil = self.ml.entrenar_y_registrar(df_bbva, k=3, experimento=EXP_BASE, ticker="BBVA.MC")
        self.view.mostrar_resultado_kmeans(3, sil, preds.groupBy("prediction").count())
        self.view.mostrar_comentario_scaler()

    def ejecutar_ej3b(self) -> int:
        df_bbva = self.ml.preparar_datos_ticker(self.lake.leer_delta(GOLD_HECHO), "BBVA.MC")
        best = self.ml.buscar_mejor_k_hyperopt(df_bbva, experimento=EXP_HYPEROPT, ticker="BBVA.MC")
        self.view.mostrar_mejor_k(best["k"])
        self.view.mostrar_comentario_semillas()
        return best["k"]

    def ejecutar_ej3c(self) -> None:
        runs_df = self.ml.listar_runs_ordenadas(EXP_HYPEROPT)
        self.view.mostrar_runs_mlflow(runs_df)

    def ejecutar_ej3d(self, mejor_k: int) -> None:
        df_bbva = self.ml.preparar_datos_ticker(self.lake.leer_delta(GOLD_HECHO), "BBVA.MC")
        self.ml.guardar_features(df_bbva, FEATURES_BBVA, version=1)

        # Recuperamos la versión 1 y comparamos con el entrenamiento sobre los mismos datos
        df_v1 = self.ml.leer_features(FEATURES_BBVA, version=1)
        _, _, sil_orig = self.ml.entrenar_y_registrar(
            df_bbva, k=mejor_k, experimento=EXP_BASE, ticker="BBVA.MC", guardar_modelo=False
        )
        _, _, sil_v1 = self.ml.entrenar_y_registrar(
            df_v1, k=mejor_k, experimento=EXP_BASE, ticker="BBVA.MC", guardar_modelo=False
        )
        self.view.mostrar_comprobacion_feature_store(sil_orig, sil_v1)
