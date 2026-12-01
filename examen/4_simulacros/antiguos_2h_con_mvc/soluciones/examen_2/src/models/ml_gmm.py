"""Modelo de ML no supervisado: GaussianMixture con probabilidades, Hyperopt y MLflow."""
import random
import numpy as np
import pandas as pd
import mlflow
import mlflow.spark
from hyperopt import STATUS_OK, Trials, fmin, hp, tpe
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import GaussianMixture
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, functions as F

from src.config.paths import MLRUNS_ARTIFACTS_URI, MLRUNS_DIR, MLRUNS_URI

SEED = 42
FEATURE_COLS = ["Consumo_MWh", "Consumo_Por_Habitante_kWh", "Ratio_Consumo_Renovable"]
MAX_ITER_OPCIONES = [50, 100]


class GmmMLModel:
    """Encapsula Pipeline GMM, extracción de probabilidades, Hyperopt y tracking en MLflow."""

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

    def preparar_datos(self, df_hecho: DataFrame) -> DataFrame:
        return df_hecho.select("Fecha", "CCAA", *FEATURE_COLS).dropna(subset=FEATURE_COLS)

    def construir_pipeline(self, k: int, max_iter: int = 100, seed: int = SEED) -> Pipeline:
        assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="raw_features")
        scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)
        gmm = GaussianMixture(
            featuresCol="features",
            predictionCol="prediction",
            probabilityCol="probability",
            k=k,
            maxIter=max_iter,
            seed=seed,
        )
        return Pipeline(stages=[assembler, scaler, gmm])

    def evaluar_silhouette(self, predictions: DataFrame) -> float:
        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="prediction",
            metricName="silhouette",
        )
        return float(evaluator.evaluate(predictions))

    def anadir_probabilidad_maxima(self, predictions: DataFrame) -> DataFrame:
        """Extrae la probabilidad máxima del vector probability de GMM sin usar UDF."""
        return predictions.withColumn("prob_max", F.array_max(vector_to_array("probability")))

    def entrenar_y_registrar(
        self,
        df: DataFrame,
        k: int,
        experimento: str,
        max_iter: int = 100,
        seed: int = SEED,
        guardar_modelo: bool = True,
    ) -> tuple[PipelineModel, DataFrame, float, float, list[float]]:
        self._seleccionar_experimento(experimento)
        pipeline = self.construir_pipeline(k=k, max_iter=max_iter, seed=seed)
        with mlflow.start_run():
            model = pipeline.fit(df)
            preds = self.anadir_probabilidad_maxima(model.transform(df))
            sil = self.evaluar_silhouette(preds)
            gmm_stage = model.stages[-1]
            log_lik = float(gmm_stage.summary.logLikelihood)
            weights = [float(w) for w in gmm_stage.weights]

            mlflow.log_param("k", k)
            mlflow.log_param("maxIter", max_iter)
            mlflow.log_param("seed", seed)
            mlflow.log_metric("silhouette", sil)
            mlflow.log_metric("log_likelihood", log_lik)
            if guardar_modelo:
                mlflow.spark.log_model(model, artifact_path="gmm_pipeline")
        return model, preds, sil, log_lik, weights

    def buscar_hiperparametros_hyperopt(
        self,
        df: DataFrame,
        experimento: str,
        max_evals: int = 6,
    ) -> dict:
        self._seleccionar_experimento(experimento)
        df_cached = df.cache()
        df_cached.count()

        space = {
            "k": hp.quniform("k", 2, 6, 1),
            "maxIter": hp.choice("maxIter", MAX_ITER_OPCIONES),
        }

        def objective(params):
            k = int(params["k"])
            max_iter = int(params["maxIter"])
            _, _, sil, _, _ = self.entrenar_y_registrar(
                df_cached,
                k=k,
                experimento=experimento,
                max_iter=max_iter,
                seed=SEED,
                guardar_modelo=False,
            )
            return {"loss": -sil, "status": STATUS_OK}

        trials = Trials()
        best = fmin(
            fn=objective,
            space=space,
            algo=tpe.suggest,
            max_evals=max_evals,
            trials=trials,
            rstate=np.random.default_rng(SEED),
            show_progressbar=False,
        )
        df_cached.unpersist()
        return {
            "k": int(best["k"]),
            "maxIter": MAX_ITER_OPCIONES[int(best["maxIter"])],
        }

    def listar_runs_ordenadas(self, experimento: str) -> pd.DataFrame:
        exp = mlflow.get_experiment_by_name(experimento)
        runs_df = mlflow.search_runs(experiment_ids=[exp.experiment_id])
        return runs_df.sort_values(by="metrics.silhouette", ascending=False)

    def perfilar_clusters(self, preds: DataFrame) -> DataFrame:
        return (
            preds.groupBy("prediction")
            .agg(
                F.count("*").alias("filas"),
                F.round(F.avg("Consumo_MWh"), 1).alias("media_consumo_mwh"),
                F.round(F.avg("Consumo_Por_Habitante_kWh"), 2).alias("media_kwh_hab"),
                F.round(F.avg("Ratio_Consumo_Renovable"), 2).alias("media_ratio_ren"),
                F.round(F.avg("prob_max"), 4).alias("prob_max_media"),
            )
            .orderBy("prediction")
        )
