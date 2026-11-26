"""Búsqueda automatizada de hiperparámetros con Hyperopt conectada a MLflow."""
import numpy as np
from hyperopt import STATUS_OK, Trials, fmin, space_eval, tpe
from pyspark.sql import DataFrame

from src.config.ml_config import (
    FEATURES_COLS,
    MAX_EVALS,
    METRICA_BASE,
    METRICA_BUSQUEDA,
    SEED_HYPEROPT,
    SEED_MODELO,
    espacio_kmeans,
)
from src.models.clustering_pipeline import ClusteringPipelineModel
from src.models.experiment_tracker import ExperimentTrackerModel


class HyperparamSearchModel:
    """Optimiza el número de clusters k con Hyperopt registrando cada intento en MLflow."""

    def __init__(self, clustering: ClusteringPipelineModel, tracker: ExperimentTrackerModel):
        """Inicializa el buscador recibiendo el pipeline de clustering y el tracker de MLflow.

        Parámetros:
            clustering (ClusteringPipelineModel): modelo encargado de entrenar y evaluar el pipeline.
            tracker (ExperimentTrackerModel): modelo encargado de registrar runs en MLflow.
        """
        # Inyectamos ambos modelos para respetar la responsabilidad única
        self.clustering = clustering
        self.tracker = tracker

    def buscar_k(
        self,
        df: DataFrame,
        experimento: str,
        ticker: str,
        columnas: list = None,
        version_features: int = None,
    ) -> dict:
        """Ejecuta una búsqueda TPE con Hyperopt para encontrar el mejor k minimizando Davies-Bouldin.

        Parámetros:
            df (DataFrame): DataFrame de entrada con las columnas de features.
            experimento (str): nombre del experimento en MLflow, p. ej. ``"kmeans_BBVA"``.
            ticker (str): identificador del conjunto de datos, p. ej. ``"BBVA.MC"``.
            columnas (list, opcional): lista de features; por defecto ``FEATURES_COLS``.
            version_features (int, opcional): versión del Feature Store si aplica.

        Devuelve:
            dict: mejor configuración encontrada decodificada con ``space_eval``, p. ej. ``{"k": 6.0}``.
        """
        # Fijamos la lista de columnas que se entrenarán y registrarán como parámetro
        cols = columnas or FEATURES_COLS

        def objetivo(params):
            """Función objetivo que Hyperopt minimiza en cada iteración."""
            # hp.quniform devuelve float (p. ej. 6.0), por lo que lo convertimos a entero para KMeans
            k = int(params["k"])
            # SEED_MODELO fija la inicialización aleatoria de los centroides de KMeans en cada intento
            modelo, sil, db = self.clustering.evaluar_k(df, k, cols, SEED_MODELO)
            # Registramos parámetros, métricas y el PipelineModel entrenado como artefacto en MLflow
            self.tracker.registrar_clustering(
                experimento,
                {
                    "algoritmo": "kmeans",
                    "k": k,
                    "ticker": ticker,
                    "seed_modelo": SEED_MODELO,
                    "seed_hyperopt": SEED_HYPEROPT,
                    "features": ",".join(cols),
                    "version_features": version_features if version_features is not None else "n/a",
                },
                {METRICA_BUSQUEDA: db, METRICA_BASE: sil},
                modelo,
            )
            # Hyperopt minimiza "loss": Davies-Bouldin ya es "menor es mejor", así que se pasa directa
            return {"loss": db, "status": STATUS_OK}

        # Trials almacena el historial interno de evaluaciones y pérdidas de Hyperopt
        trials = Trials()
        # Nota: tpe.suggest usa por defecto n_startup_jobs=20 intentos aleatorios antes de construir su
        # modelo sustituto TPE, así que con MAX_EVALS=10 la búsqueda es en la práctica aleatoria
        # (totalmente reproducible gracias a rstate).
        # rstate fija la secuencia pseudoaleatoria de propuesta para repetir exactamente los k probados
        mejor = fmin(
            fn=objetivo,
            space=espacio_kmeans(),
            algo=tpe.suggest,
            max_evals=MAX_EVALS,
            trials=trials,
            rstate=np.random.default_rng(SEED_HYPEROPT),
            show_progressbar=False,
        )
        # space_eval traduce el resultado de fmin al valor real del espacio definido
        return space_eval(espacio_kmeans(), mejor)
