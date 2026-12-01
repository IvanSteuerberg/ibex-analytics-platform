"""Modelo MLOps avanzado: Feature Store versionado + Hyperopt (KMeans vs GMM) + MLflow + Export Power BI."""
import random
import numpy as np
import pandas as pd
import mlflow
import mlflow.spark
from hyperopt import STATUS_OK, Trials, fmin, hp, space_eval, tpe
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import GaussianMixture, KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, functions as F

from src.config.paths import MLRUNS_ARTIFACTS_URI, MLRUNS_DIR, MLRUNS_URI

SEED = 42
CLAVE_COLS = ["fecha", "sensor_id", "zona_id"]
FEATURES_V1 = ["pm25", "no2", "flujo_vehiculos"]
FEATURES_V2 = ["pm25", "no2", "flujo_vehiculos", "ruido_db", "pm25_media_movil_7d"]


class AutoClusteringMLModel:
    """Gestiona Feature Store versionado, búsqueda Hyperopt con subespacios (KMeans vs GMM) y MLflow."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        random.seed(SEED)
        np.random.seed(SEED)
        MLRUNS_DIR.mkdir(parents=True, exist_ok=True)
        mlflow.set_tracking_uri(MLRUNS_URI)

    @staticmethod
    def _seleccionar_experimento(experimento: str) -> None:
        if mlflow.get_experiment_by_name(experimento) is None:
            mlflow.create_experiment(experimento, artifact_location=MLRUNS_ARTIFACTS_URI)
        mlflow.set_experiment(experimento)

    # --- Feature Store versionado ---

    def guardar_version_features(
        self,
        df_hecho: DataFrame,
        ruta: str,
        feature_cols: list[str],
        version: int,
        modo: str = "append",
    ) -> None:
        df_v = (
            df_hecho
            .select(*CLAVE_COLS, *feature_cols)
            .dropna(subset=feature_cols)
            .withColumn("version", F.lit(version))
        )
        escritor = df_v.write.format("delta").mode(modo)
        if modo == "overwrite":
            escritor = escritor.option("overwriteSchema", "true")
        else:
            escritor = escritor.option("mergeSchema", "true")
        escritor.save(ruta)

    def leer_version_features(self, ruta: str, version: int, feature_cols: list[str]) -> DataFrame:
        return (
            self.spark.read.format("delta")
            .load(ruta)
            .filter(F.col("version") == version)
            .select(*CLAVE_COLS, *feature_cols)
            .dropna(subset=feature_cols)
        )

    # --- Pipeline dinámico (KMeans o GMM) ---

    def construir_pipeline(
        self,
        algoritmo: str,
        feature_cols: list[str],
        k: int,
        max_iter: int,
        seed: int = SEED,
    ) -> Pipeline:
        assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")
        scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)
        if algoritmo == "kmeans":
            estimador = KMeans(featuresCol="features", predictionCol="prediction", k=k, maxIter=max_iter, seed=seed)
        elif algoritmo == "gmm":
            estimador = GaussianMixture(
                featuresCol="features",
                predictionCol="prediction",
                probabilityCol="probability",
                k=k,
                maxIter=max_iter,
                seed=seed,
            )
        else:
            raise ValueError(f"Algoritmo no soportado: {algoritmo}")
        return Pipeline(stages=[assembler, scaler, estimador])

    def evaluar_silhouette(self, predictions: DataFrame) -> float:
        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="prediction",
            metricName="silhouette",
        )
        return float(evaluator.evaluate(predictions))

    def entrenar_y_registrar(
        self,
        df: DataFrame,
        algoritmo: str,
        feature_cols: list[str],
        feature_version: int,
        k: int,
        max_iter: int,
        experimento: str,
        guardar_modelo: bool = False,
    ) -> tuple[PipelineModel, DataFrame, float]:
        self._seleccionar_experimento(experimento)
        pipeline = self.construir_pipeline(algoritmo, feature_cols, k=k, max_iter=max_iter, seed=SEED)
        with mlflow.start_run():
            model = pipeline.fit(df)
            preds = model.transform(df)
            sil = self.evaluar_silhouette(preds)

            mlflow.log_param("algoritmo", algoritmo)
            mlflow.log_param("k", k)
            mlflow.log_param("maxIter", max_iter)
            mlflow.log_param("feature_version", feature_version)
            mlflow.log_param("seed", SEED)
            mlflow.log_metric("silhouette", sil)

            stage_final = model.stages[-1]
            if algoritmo == "kmeans":
                mlflow.log_metric("training_cost", float(stage_final.summary.trainingCost))
            else:
                mlflow.log_metric("log_likelihood", float(stage_final.summary.logLikelihood))

            if guardar_modelo:
                mlflow.spark.log_model(model, artifact_path="best_clustering_pipeline")

        return model, preds, sil

    # --- Hyperopt eligiendo algoritmo (hp.choice con subespacios anidados) ---

    def buscar_con_hyperopt(
        self,
        df: DataFrame,
        feature_cols: list[str],
        feature_version: int,
        experimento: str,
        max_evals: int = 6,
    ) -> dict:
        self._seleccionar_experimento(experimento)
        df_cached = df.cache()
        df_cached.count()

        space = hp.choice("algoritmo_cfg", [
            {
                "tipo": "kmeans",
                "k": hp.quniform("km_k", 2, 5, 1),
                "maxIter": hp.choice("km_iter", [20, 40]),
            },
            {
                "tipo": "gmm",
                "k": hp.quniform("gmm_k", 2, 5, 1),
                "maxIter": hp.choice("gmm_iter", [30, 60]),
            },
        ])

        def objective(params):
            algo = params["tipo"]
            k = int(params["k"])
            max_iter = int(params["maxIter"])
            _, _, sil = self.entrenar_y_registrar(
                df_cached,
                algoritmo=algo,
                feature_cols=feature_cols,
                feature_version=feature_version,
                k=k,
                max_iter=max_iter,
                experimento=experimento,
                guardar_modelo=False,
            )
            return {"loss": -sil, "status": STATUS_OK}

        trials = Trials()
        best_raw = fmin(
            fn=objective,
            space=space,
            algo=tpe.suggest,
            max_evals=max_evals,
            trials=trials,
            rstate=np.random.default_rng(SEED),
            show_progressbar=False,
        )
        df_cached.unpersist()

        best_eval = space_eval(space, best_raw)
        return {
            "algoritmo": best_eval["tipo"],
            "k": int(best_eval["k"]),
            "maxIter": int(best_eval["maxIter"]),
            "feature_version": feature_version,
            "experimento": experimento,
        }

    # --- Consulta multi-experimento en MLflow ---

    def consultar_todos_experimentos(self, prefijo: str = "sensores_features_") -> dict[str, pd.DataFrame]:
        resultados: dict[str, pd.DataFrame] = {}
        for exp in mlflow.search_experiments():
            if not exp.name.startswith(prefijo):
                continue
            runs_df = mlflow.search_runs(experiment_ids=[exp.experiment_id])
            if not runs_df.empty:
                resultados[exp.name] = runs_df.sort_values(by="metrics.silhouette", ascending=False)
        return resultados

    # --- Export plano de predicciones para Power BI ---

    def preparar_export_clusters(self, preds: DataFrame, df_hecho: DataFrame, algoritmo: str) -> DataFrame:
        # Garantizamos que ruido_db siempre esté disponible aunque haya ganado v1 (3 features)
        cols_base = preds.select("fecha", "sensor_id", "zona_id", "prediction")
        if algoritmo == "gmm" and "probability" in preds.columns:
            cols_base = preds.withColumn("prob_max", F.round(F.array_max(vector_to_array("probability")), 4)).select(
                "fecha", "sensor_id", "zona_id", "prediction", "prob_max"
            )
        metricas = df_hecho.select("fecha", "sensor_id", "pm25", "no2", "ruido_db", "flujo_vehiculos")
        df_final = cols_base.join(metricas, on=["fecha", "sensor_id"], how="inner")
        cols_orden = ["fecha", "sensor_id", "zona_id", "pm25", "no2", "ruido_db", "flujo_vehiculos", "prediction"]
        if "prob_max" in df_final.columns:
            cols_orden.append("prob_max")
        return df_final.select(*cols_orden)

    def perfilar_clusters(self, df_export: DataFrame) -> DataFrame:
        return (
            df_export.groupBy("prediction")
            .agg(
                F.count("*").alias("registros"),
                F.round(F.avg("pm25"), 2).alias("pm25_medio"),
                F.round(F.avg("no2"), 2).alias("no2_medio"),
                F.round(F.avg("ruido_db"), 2).alias("ruido_medio"),
                F.round(F.avg("flujo_vehiculos"), 0).alias("flujo_medio"),
            )
            .orderBy("prediction")
        )
