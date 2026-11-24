"""Controlador del Examen 2: orquesta Parte A y Parte C."""
from pyspark.sql import SparkSession, functions as F

from src.config.paths import (
    BRONZE_CCAA,
    BRONZE_CONSUMO,
    CCAA_JSON_PATH,
    CONSUMO_ACT_CSV,
    CONSUMO_ANCHO_CSV,
    EXPORT_DIM_CCAA,
    EXPORT_DIM_FECHA,
    EXPORT_HECHO,
    GOLD_DIM_CCAA,
    GOLD_DIM_FECHA,
    GOLD_HECHO,
    SILVER_CCAA,
    SILVER_CONSUMO,
)
from src.models.consumo_data import ConsumoDataModel
from src.models.delta_lake import DeltaLakeModel
from src.models.gold_data import GoldDataModel
from src.models.ml_gmm import GmmMLModel
from src.views.console_view import ConsoleView

EXP_BASE = "gmm_consumo_base"
EXP_HYPEROPT = "gmm_consumo_hyperopt"


class ExamController:
    """Orquesta todos los ejercicios ejecutables del Examen 2."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.lake = DeltaLakeModel(spark)
        self.consumo = ConsumoDataModel(spark)
        self.gold = GoldDataModel(spark)
        self.ml = GmmMLModel(spark)
        self.view = ConsoleView()

    def ejecutar_ej1a(self) -> None:
        df_ancho = self.consumo.leer_consumo_ancho_csv(CONSUMO_ANCHO_CSV)
        self.lake.escribir_delta(df_ancho, BRONZE_CONSUMO, modo="overwrite", overwrite_schema=True)

        df_ccaa = self.consumo.leer_ccaa_json(CCAA_JSON_PATH)
        self.lake.escribir_delta(df_ccaa, BRONZE_CCAA, modo="overwrite", overwrite_schema=True)

        self.view.mostrar_esquema(df_ancho)
        self.view.mostrar_conteo("bronze/consumo_ancho", df_ancho.count())
        self.view.mostrar_esquema(df_ccaa)
        self.view.mostrar_conteo("bronze/ccaa", df_ccaa.count())
        self.view.mostrar_comentario_ancho()

    def ejecutar_ej1b(self) -> None:
        df_ancho = self.lake.leer_delta(BRONZE_CONSUMO)
        df_consumo_silver = self.consumo.limpiar_consumo_ancho(df_ancho)
        self.lake.escribir_delta(df_consumo_silver, SILVER_CONSUMO, modo="overwrite", overwrite_schema=True)

        df_ccaa_bronze = self.lake.leer_delta(BRONZE_CCAA)
        df_ccaa_silver = self.consumo.limpiar_ccaa(df_ccaa_bronze)
        self.lake.escribir_delta(df_ccaa_silver, SILVER_CCAA, modo="overwrite", overwrite_schema=True)

        sin_cruce = self.consumo.detectar_sin_cruce(df_consumo_silver, df_ccaa_silver).count()

        self.view.mostrar_conteo("bronze/consumo_ancho", df_ancho.count())
        self.view.mostrar_conteo("silver/consumo (largo limpio)", df_consumo_silver.count())
        self.view.mostrar_esquema(df_consumo_silver)
        self.view.mostrar_dataframe(df_ccaa_silver, n=10)
        self.view.mostrar_conteo("Filas de silver/consumo sin cruce en silver/ccaa (left_anti)", sin_cruce)

    def _valor_madrid_29_mayo(self) -> float:
        fila = (
            self.lake.leer_delta(SILVER_CONSUMO)
            .filter((F.col("Fecha") == F.lit("2025-05-29")) & (F.col("CCAA") == "Madrid"))
            .select("Consumo_MWh")
            .collect()[0]
        )
        return float(fila["Consumo_MWh"])

    def ejecutar_ej1c(self) -> None:
        antes = self.lake.contar_filas_delta(SILVER_CONSUMO)
        val_antes = self._valor_madrid_29_mayo()

        df_act = self.consumo.limpiar_consumo_ancho(self.consumo.leer_consumo_ancho_csv(CONSUMO_ACT_CSV))
        self.lake.merge_upsert(df_act, SILVER_CONSUMO, claves=["Fecha", "CCAA"])
        tras_1 = self.lake.contar_filas_delta(SILVER_CONSUMO)
        val_despues = self._valor_madrid_29_mayo()

        # Segunda ejecución para comprobar idempotencia
        self.lake.merge_upsert(df_act, SILVER_CONSUMO, claves=["Fecha", "CCAA"])
        tras_2 = self.lake.contar_filas_delta(SILVER_CONSUMO)

        self.view.mostrar_merge_resumen(antes, tras_1, tras_2, val_antes, val_despues)

    def ejecutar_ej1d(self) -> None:
        v_previa = self.lake.obtener_version(SILVER_CONSUMO)
        antes = self.lake.contar_filas_delta(SILVER_CONSUMO)

        self.lake.borrar_filas(SILVER_CONSUMO, "CCAA = 'Aragon'")
        despues = self.lake.contar_filas_delta(SILVER_CONSUMO)

        self.view.mostrar_dataframe(self.lake.historial(SILVER_CONSUMO), n=10)
        filas_v_previa = self.lake.leer_delta(SILVER_CONSUMO, version=v_previa).count()

        self.lake.restaurar_version(SILVER_CONSUMO, v_previa)
        filas_restore = self.lake.contar_filas_delta(SILVER_CONSUMO)
        self.view.mostrar_delete_timetravel(antes, despues, filas_v_previa, filas_restore)

    def ejecutar_ej1e(self) -> None:
        df_consumo = self.lake.leer_delta(SILVER_CONSUMO)
        df_ccaa = self.lake.leer_delta(SILVER_CCAA)

        hecho = self.gold.construir_hecho_consumo(df_consumo, df_ccaa)
        dim_ccaa = self.gold.construir_dim_ccaa(df_ccaa)
        dim_fecha = self.gold.construir_dim_fecha(df_consumo)

        self.lake.escribir_delta(hecho, GOLD_HECHO, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(dim_ccaa, GOLD_DIM_CCAA, modo="overwrite", overwrite_schema=True)
        self.lake.escribir_delta(dim_fecha, GOLD_DIM_FECHA, modo="overwrite", overwrite_schema=True)

        tablas = {
            "hecho_consumo": (GOLD_HECHO, EXPORT_HECHO),
            "dim_ccaa": (GOLD_DIM_CCAA, EXPORT_DIM_CCAA),
            "dim_fecha": (GOLD_DIM_FECHA, EXPORT_DIM_FECHA),
        }
        for nombre, (origen, destino) in tablas.items():
            self.lake.exportar_parquet(self.lake.leer_delta(origen), destino)
            self.view.mostrar_conteo(f"export/{nombre}", self.lake.leer_parquet(destino).count())
        self.view.mostrar_dataframe(hecho, n=5)

    def ejecutar_ej3a(self) -> None:
        df_ml = self.ml.preparar_datos(self.lake.leer_delta(GOLD_HECHO))
        _, preds, sil, log_lik, weights = self.ml.entrenar_y_registrar(df_ml, k=3, experimento=EXP_BASE)
        ambiguos = preds.filter(F.col("prob_max") < 0.70).count()
        muestra = preds.select(
            "Fecha", "CCAA", "prediction",
            F.round("prob_max", 4).alias("prob_max"),
            "probability",
        )
        self.view.mostrar_resultado_gmm(3, weights, log_lik, sil, ambiguos, muestra)

    def ejecutar_ej3b(self) -> dict:
        df_ml = self.ml.preparar_datos(self.lake.leer_delta(GOLD_HECHO))
        best = self.ml.buscar_hiperparametros_hyperopt(df_ml, experimento=EXP_HYPEROPT, max_evals=6)
        self.view.mostrar_mejor_config_gmm(best)
        return best

    def ejecutar_ej3c(self) -> None:
        runs_df = self.ml.listar_runs_ordenadas(EXP_HYPEROPT)
        self.view.mostrar_runs_gmm(runs_df)

    def ejecutar_ej3d(self, mejor_cfg: dict) -> None:
        df_ml = self.ml.preparar_datos(self.lake.leer_delta(GOLD_HECHO))
        _, preds, _, _, _ = self.ml.entrenar_y_registrar(
            df_ml,
            k=mejor_cfg["k"],
            max_iter=mejor_cfg["maxIter"],
            experimento=EXP_BASE,
            guardar_modelo=False,
        )
        self.view.mostrar_dataframe(self.ml.perfilar_clusters(preds), n=10)
