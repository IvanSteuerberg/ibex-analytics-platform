"""BLOQUE 4 - Aprendizaje no supervisado y MLOps (Práctica 3).

Entrada: data/export/gold/hecho_cotizacion (Parquet).
Salidas: examen/4_simulacros/v1_tipo_10pts/salida/lake/features (Delta) y examen/4_simulacros/v1_tipo_10pts/salida/mlruns (MLflow).
Necesita: pip install mlflow hyperopt
"""
import os
import random

# MLflow 3.x rechaza el backend de ficheros (file:///.../mlruns) del enunciado salvo que se permita
# explícitamente. Tiene que estar definido ANTES de crear el experimento.
os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow
import numpy as np
from hyperopt import STATUS_OK, Trials, fmin, hp, tpe
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from comun import DELTA_FEATURES, HECHOS_PARQUET, MLRUNS, get_spark

SEED = 42
FEATURES = ["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Retorno_Diario_Pct"]
TICKER = "SAN.MC"
EXPERIMENTO = "examen_kmeans_SAN"

# Semillas de Python y numpy (por si alguna librería las usa)
random.seed(SEED)
np.random.seed(SEED)


# ======================= Funciones (modelo) =======================

def construir_features(spark, ticker: str) -> DataFrame:
    """Clave (Ticker, Date) + las columnas de features, sin nulos (el primer día no tiene retorno)."""
    return (spark.read.parquet(HECHOS_PARQUET)
            .filter(F.col("Ticker") == ticker)
            .select("Ticker", "Date", *FEATURES)
            .dropna(subset=FEATURES))


def guardar_features(df: DataFrame, version: int, ruta: str = DELTA_FEATURES):
    """Feature store hecho a mano: tabla Delta con una columna version. Si la versión ya existe, la sustituye."""
    (df.withColumn("version", F.lit(version))
       .write.format("delta").mode("overwrite")
       .option("replaceWhere", f"version = {version}")
       .save(ruta))


def leer_features(spark, version: int, ruta: str = DELTA_FEATURES) -> DataFrame:
    return spark.read.format("delta").load(ruta).filter(F.col("version") == version)


def crear_pipeline(k: int) -> Pipeline:
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="features_raw")
    # Rango y retorno están en escalas distintas: sin escalar, la distancia la dominaría la de mayor varianza
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)
    kmeans = KMeans(featuresCol="features", k=k, seed=1)  # seed del modelo: fija los centroides iniciales
    return Pipeline(stages=[assembler, scaler, kmeans])


def evaluar(predicciones: DataFrame) -> float:
    evaluador = ClusteringEvaluator(featuresCol="features", predictionCol="prediction", metricName="silhouette")
    return evaluador.evaluate(predicciones)


def entrenar_y_registrar(df: DataFrame, k: int, version_features: int):
    """Entrena el pipeline dentro de una run de MLflow y registra parámetros y métrica."""
    with mlflow.start_run() as run:
        modelo = crear_pipeline(k).fit(df)
        predicciones = modelo.transform(df)
        silhouette = evaluar(predicciones)
        mlflow.log_param("k", k)
        mlflow.log_param("seed", 1)
        mlflow.log_param("features", ",".join(FEATURES))
        mlflow.log_param("version_features", version_features)
        mlflow.log_metric("silhouette", silhouette)
    return modelo, predicciones, silhouette, run.info.run_id


def buscar_mejor_k(df: DataFrame, version_features: int, max_evals: int = 6) -> int:
    space = {"k": hp.quniform("k", 2, 8, 1)}  # 2..8, llega como float

    def objetivo(params):
        k = int(params["k"])
        _, _, silhouette, _ = entrenar_y_registrar(df, k, version_features)
        return {"loss": -silhouette, "status": STATUS_OK}  # Hyperopt minimiza: -silhouette

    best = fmin(fn=objetivo, space=space, algo=tpe.suggest, max_evals=max_evals,
                trials=Trials(),
                rstate=np.random.default_rng(SEED))  # seed de Hyperopt: fija QUÉ valores de k se prueban
    return int(best["k"])


def runs_ordenadas(nombre_experimento: str, metrica: str = "silhouette"):
    experimento = mlflow.get_experiment_by_name(nombre_experimento)
    runs = mlflow.search_runs(experiment_ids=[experimento.experiment_id])
    return runs.sort_values(by=f"metrics.{metrica}", ascending=False)


def resumen_clusters(predicciones: DataFrame) -> DataFrame:
    return (predicciones.groupBy("prediction")
            .agg(F.count("*").alias("Dias"),
                 *[F.round(F.avg(c), 2).alias(c) for c in FEATURES])
            .orderBy("prediction"))


# ======================= Ejercicios =======================

def main():
    spark = get_spark()
    mlflow.set_tracking_uri(MLRUNS.as_uri())
    mlflow.set_experiment(EXPERIMENTO)

    # Ej4-a
    print("Ej4-a")
    guardar_features(construir_features(spark, TICKER), version=1)
    features_v1 = leer_features(spark, version=1)
    print(f"Filas de la versión 1: {features_v1.count()}")
    features_v1.show(3)

    # Ej4-b
    print("Ej4-b")
    _, pred, silhouette, run_id = entrenar_y_registrar(features_v1, k=3, version_features=1)
    print(f"k=3 -> silhouette = {silhouette:.4f} (run {run_id})")
    resumen_clusters(pred).show()

    # Ej4-c
    print("Ej4-c")
    mejor_k = buscar_mejor_k(features_v1, version_features=1)
    print(f"Mejor número de clusters según Hyperopt: k = {mejor_k}")
    # seed=1 de KMeans: fija la inicialización de los centroides -> mismo k, mismo resultado.
    # rstate de Hyperopt: fija la secuencia de valores de k que propone TPE -> misma búsqueda.

    # Ej4-d
    print("Ej4-d")
    for _, fila in runs_ordenadas(EXPERIMENTO).iterrows():
        print(f"Run {fila['run_id']} | k={fila['params.k']} | features v{fila['params.version_features']} | "
              f"silhouette={fila['metrics.silhouette']:.4f}")

    # Ej4-e (opcional)
    print("Ej4-e")
    _, _, s1, _ = entrenar_y_registrar(leer_features(spark, version=1), k=mejor_k, version_features=1)
    _, _, s2, _ = entrenar_y_registrar(leer_features(spark, version=1), k=mejor_k, version_features=1)
    print(f"Reentreno 1: {s1:.6f} | Reentreno 2: {s2:.6f} | ¿Iguales? {s1 == s2}")
    print("Mismas features (versión 1 guardada) + misma seed -> mismo modelo: el experimento es reproducible.")

    spark.stop()


if __name__ == "__main__":
    main()
