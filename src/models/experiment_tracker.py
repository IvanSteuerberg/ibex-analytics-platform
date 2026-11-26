"""Gestión y consulta de experimentos, runs y artefactos de Spark en MLflow."""
from src.config.ml_config import silenciar_ruido
import mlflow
import mlflow.spark

# Reaplicamos el nivel ERROR tras importar mlflow porque su inicialización reconfigura loggers
silenciar_ruido()


class ExperimentTrackerModel:
    """Encapsula todas las operaciones de seguimiento y consulta en MLflow (tracking local)."""

    def __init__(self, tracking_uri: str):
        """Configura el URI de almacenamiento de MLflow al instanciar el tracker.

        Parámetros:
            tracking_uri (str): URI local o remota donde MLflow guarda experimentos y runs,
                p. ej. ``MLFLOW_TRACKING_URI`` (``file:///.../mlruns``).
        """
        # Indicamos a MLflow dónde leer y escribir el historial de experimentos
        mlflow.set_tracking_uri(tracking_uri)

    def seleccionar_experimento(self, nombre: str):
        """Crea (si no existe) y activa el experimento indicado en MLflow.

        Parámetros:
            nombre (str): nombre del experimento, p. ej. ``"kmeans_BBVA"``.
        """
        mlflow.set_experiment(nombre)

    def registrar_clustering(self, nombre_experimento: str, params: dict, metricas: dict, modelo):
        """Registra una run completa (parámetros, métricas y modelo Spark) en el experimento indicado.

        Parámetros:
            nombre_experimento (str): nombre del experimento destino, p. ej. ``"gmm_mercado"``.
            params (dict): diccionario de hiperparámetros y metadatos (``algoritmo``, ``k``, ``seed_modelo``, etc.).
            metricas (dict): diccionario de métricas numéricas (``davies_bouldin``, ``silhouette``).
            modelo: ``PipelineModel`` de Spark entrenado que se serializa en ``artifacts/modelo``.
        """
        # Activamos el experimento antes de abrir la run
        self.seleccionar_experimento(nombre_experimento)
        # El bloque with abre la run y garantiza su cierre con estado FINISHED al terminar
        with mlflow.start_run():
            # Guardamos todos los parámetros de configuración de la ejecución
            mlflow.log_params(params)
            # Guardamos todas las métricas evaluadas
            mlflow.log_metrics(metricas)
            # Serializamos el PipelineModel completo de Spark como artefacto asociado a la run
            mlflow.spark.log_model(modelo, artifact_path="modelo")

    def runs_ordenadas(self, nombre_experimento: str, metrica: str, ascendente: bool = True):
        """Recupera todas las runs de un experimento ordenadas por la métrica solicitada.

        Parámetros:
            nombre_experimento (str): nombre del experimento a consultar, p. ej. ``"kmeans_BBVA"``.
            metrica (str): nombre de la métrica sin prefijo, p. ej. ``"davies_bouldin"``.
            ascendente (bool): ``True`` si menor es mejor (Davies-Bouldin), ``False`` si mayor es mejor.

        Devuelve:
            pandas.DataFrame | None: DataFrame de pandas con columnas ``run_id``, ``params.*`` y
                ``metrics.*`` ordenado por ``metrics.<metrica>``, o ``None`` si el experimento no existe.
        """
        # Buscamos los metadatos del experimento por nombre para obtener su experiment_id
        experimento = mlflow.get_experiment_by_name(nombre_experimento)
        if experimento is None:
            return None
        # search_runs devuelve un DataFrame de pandas con todas las runs del experimento
        runs = mlflow.search_runs(experiment_ids=[experimento.experiment_id])
        if runs.empty:
            return runs
        # Ordenamos el DataFrame por la columna metrics.<metrica> según el criterio indicado
        return runs.sort_values(by=f"metrics.{metrica}", ascending=ascendente)

    def listar_experimentos(self, prefijo: str = "") -> list:
        """Lista los nombres de los experimentos registrados cuyo nombre empiece por un prefijo.

        Parámetros:
            prefijo (str, opcional): filtro inicial de nombre, p. ej. ``"kmeans_"``.

        Devuelve:
            list[str]: lista de nombres de experimentos que cumplen el prefijo.
        """
        # Filtramos todos los experimentos activos devueltos por MLflow
        return [e.name for e in mlflow.search_experiments() if e.name.startswith(prefijo)]

    def mejor_run(self, nombre_experimento: str, metrica: str, ascendente: bool = True):
        """Devuelve la mejor run (primera fila ordenada) de un experimento.

        Parámetros:
            nombre_experimento (str): nombre del experimento, p. ej. ``"kmeans_BBVA"``.
            metrica (str): métrica de comparación, p. ej. ``"davies_bouldin"``.
            ascendente (bool): ``True`` si menor es mejor; ``False`` si mayor es mejor.

        Devuelve:
            pandas.Series | None: fila de la mejor run, o ``None`` si no hay runs.
        """
        # Reutilizamos runs_ordenadas y tomamos la primera fila (índice 0 tras ordenar)
        runs = self.runs_ordenadas(nombre_experimento, metrica, ascendente)
        return None if runs is None or runs.empty else runs.iloc[0]
