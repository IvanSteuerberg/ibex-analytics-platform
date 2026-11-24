"""Modelo de aprendizaje no supervisado (KMeans + Pipeline + Hyperopt + MLflow + Feature Store)."""
import random
import numpy as np
import pandas as pd
import mlflow
import mlflow.spark
from hyperopt import STATUS_OK, Trials, fmin, hp, tpe
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession, functions as F

from src.config.paths import MLRUNS_ARTIFACTS_URI, MLRUNS_DIR, MLRUNS_URI

SEED = 42
FEATURE_COLS = ["Open", "Close", "Rango_Dia_Pct", "Volume"]


class KMeansMLModel:
    """Encapsula el pipeline KMeans, búsqueda Hyperopt, tracking MLflow y feature store."""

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

    def preparar_datos_ticker(self, df_hecho: DataFrame, ticker: str) -> DataFrame:
        return (
            df_hecho
            .filter(F.col("Ticker") == ticker)
            .select("Date", "Ticker", *FEATURE_COLS)
            .dropna(subset=FEATURE_COLS)
        )

    def construir_pipeline(self, k: int, seed: int = SEED) -> Pipeline:
        assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="raw_features")
        scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)
        kmeans = KMeans(featuresCol="features", predictionCol="prediction", k=k, seed=seed)
        return Pipeline(stages=[assembler, scaler, kmeans])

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
        k: int,
        experimento: str,
        ticker: str = "BBVA.MC",
        seed: int = SEED,
        guardar_modelo: bool = True,
    ) -> tuple[PipelineModel, DataFrame, float]:
        self._seleccionar_experimento(experimento)
        pipeline = self.construir_pipeline(k=k, seed=seed)
        with mlflow.start_run():
            model = pipeline.fit(df)
            predictions = model.transform(df)
            silhouette = self.evaluar_silhouette(predictions)
            mlflow.log_param("ticker", ticker)
            mlflow.log_param("k", k)
            mlflow.log_param("seed", seed)
            mlflow.log_metric("silhouette", silhouette)
            if guardar_modelo:
                mlflow.spark.log_model(model, artifact_path="kmeans_pipeline")
        return model, predictions, silhouette

    def buscar_mejor_k_hyperopt(
        self,
        df: DataFrame,
        experimento: str,
        ticker: str = "BBVA.MC",
        k_min: int = 2,
        k_max: int = 6,
        max_evals: int = 5,
    ) -> dict:
        self._seleccionar_experimento(experimento)
        df_cached = df.cache()
        df_cached.count()

        space = {"k": hp.quniform("k", k_min, k_max, 1)}

        def objective(params):
            k = int(params["k"])
            _, _, sil = self.entrenar_y_registrar(
                df_cached,
                k=k,
                experimento=experimento,
                ticker=ticker,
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
        return {"k": int(best["k"])}

    def listar_runs_ordenadas(self, experimento: str) -> pd.DataFrame:
        exp = mlflow.get_experiment_by_name(experimento)
        runs_df = mlflow.search_runs(experiment_ids=[exp.experiment_id])
        return runs_df.sort_values(by="metrics.silhouette", ascending=False)

    def guardar_features(self, df: DataFrame, ruta: str, version: int) -> None:
        df_v = df.withColumn("version", F.lit(version))
        df_v.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(ruta)

    def leer_features(self, ruta: str, version: int) -> DataFrame:
        return self.spark.read.format("delta").load(ruta).filter(F.col("version") == version)
