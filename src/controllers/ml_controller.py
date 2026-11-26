"""Controlador de la Práctica 3: orquesta feature engineering, clustering, Hyperopt y MLflow."""
from pyspark.sql import DataFrame, SparkSession

from src.config.ml_config import (
    ALGORITMOS_MERCADO,
    COLS_CORRELACION,
    DATO_MERCADO,
    FEATURES_COLS,
    FEATURES_MERCADO,
    K_MAX,
    K_MERCADO_MAX,
    K_MERCADO_MIN,
    K_MIN,
    METRICA_BASE,
    METRICA_BUSQUEDA,
    SEED_MODELO,
    TICKER_EJ1,
    TICKER_EJ5,
    VERSION_FEATURES,
    fijar_semillas,
    nombre_experimento,
)
from src.config.paths import FEATURES_PATH, GOLD_PATH_HECHO, MLFLOW_TRACKING_URI
from src.models.clustering_pipeline import ClusteringPipelineModel
from src.models.delta_lake import DeltaLakeModel
from src.models.experiment_tracker import ExperimentTrackerModel
from src.models.feature_store import FeatureStoreModel
from src.models.hyperparam_search import HyperparamSearchModel
from src.models.market_features import MarketFeaturesModel
from src.views.console_view import ConsoleView
from src.views.ml_view import MLView


class MLController:
    """Orquesta los ejercicios de la Práctica 3 (Clase 1 MLOps + Clase 2 no supervisado) sobre gold."""

    def __init__(self, spark: SparkSession):
        """Inicializa el controlador creando los modelos, vistas y fijando semillas globales.

        Parámetros:
            spark (SparkSession): sesión de Spark compartida por la aplicación,
                por ejemplo ``get_spark_session()``.
        """
        # Fijamos las semillas de Python y NumPy desde el arranque del controlador
        fijar_semillas()
        # Sesión de Spark compartida
        self.spark = spark
        # Modelo genérico de acceso a Delta Lake (reutilizado de Práctica 1/2)
        self.lake = DeltaLakeModel(spark)
        # Pipeline parametrizable de clustering (VectorAssembler -> StandardScaler -> KMeans/GMM)
        self.clustering = ClusteringPipelineModel(spark)
        # Feature store local en Delta Lake para versionar features de entrada
        self.feature_store = FeatureStoreModel(spark, FEATURES_PATH)
        # Tracker local de MLflow (único componente que conoce mlflow)
        self.tracker = ExperimentTrackerModel(MLFLOW_TRACKING_URI)
        # Buscador automático de k con Hyperopt conectado al pipeline y al tracker
        self.search = HyperparamSearchModel(self.clustering, self.tracker)
        # Modelo de ingeniería de variables y correlaciones de mercado (Clase 2)
        self.market = MarketFeaturesModel(spark)
        # Vistas encargadas de formatear e imprimir los resultados por consola
        self.view = MLView()
        self.console = ConsoleView()

    def _leer_gold(self) -> DataFrame:
        """Lee la tabla gold ``hecho_cotizacion`` desde Delta Lake."""
        return self.lake.leer_delta(GOLD_PATH_HECHO)

    def _features(self, ticker: str) -> DataFrame:
        """Carga desde gold las features estándar de Clase 1 para un ticker concreto.

        Parámetros:
            ticker (str): identificador de la empresa, p. ej. ``"BBVA.MC"``.

        Devuelve:
            DataFrame: filas filtradas del ticker con ``Ticker``, ``Date`` y ``FEATURES_COLS``.
        """
        return self.clustering.cargar_features(self._leer_gold(), ticker)

    def _registrar_evaluaciones(
        self,
        experimento: str,
        algoritmo: str,
        dato: str,
        columnas: list,
        evaluaciones: dict,
    ):
        """Registra en MLflow cada entrenamiento de un barrido manual de k.

        Parámetros:
            experimento (str): nombre del experimento en MLflow.
            algoritmo (str): nombre del algoritmo (``"kmeans"`` o ``"gmm"``).
            dato (str): identificador del dataset o ticker (p. ej. ``"BBVA.MC"`` o ``"mercado"``).
            columnas (list[str]): columnas usadas para entrenar.
            evaluaciones (dict): mapa ``{k: (modelo, silhouette, davies_bouldin)}``.
        """
        # Iteramos cada k probado y lo guardamos como una run independiente en MLflow
        for k, (modelo, sil, db) in evaluaciones.items():
            self.tracker.registrar_clustering(
                experimento,
                {
                    "algoritmo": algoritmo,
                    "k": int(k),
                    "ticker": dato,
                    "seed_modelo": SEED_MODELO,
                    "seed_hyperopt": "n/a",
                    "features": ",".join(columnas),
                    "version_features": "n/a",
                },
                {METRICA_BASE: sil, METRICA_BUSQUEDA: db},
                modelo,
            )

    def ejecutar_ej1(self):
        """Ej1: entrena un Pipeline KMeans (k=2..6) sobre BBVA (Open, Close) y registra en MLflow."""
        # Cargamos Open y Close de BBVA.MC ordenados por fecha
        df = self._features(TICKER_EJ1)
        # Evaluamos manualmente todos los k entre K_MIN (2) y K_MAX (6)
        evaluaciones = self.clustering.evaluar_ks(df, range(K_MIN, K_MAX + 1), FEATURES_COLS)
        # Nombre del experimento específico de Ej1 ("kmeans_BBVA_ej1")
        exp_ej1 = nombre_experimento("kmeans", TICKER_EJ1, "ej1")
        # Diccionario {k: silhouette} para elegir el mejor k según Silhouette
        resultados = {}
        for k, (modelo, sil, db) in evaluaciones.items():
            resultados[k] = sil
            # Registramos cada k en MLflow con parámetros, ambas métricas y el PipelineModel
            self.tracker.registrar_clustering(
                exp_ej1,
                {
                    "algoritmo": "kmeans",
                    "k": int(k),
                    "ticker": TICKER_EJ1,
                    "seed_modelo": SEED_MODELO,
                    "seed_hyperopt": "n/a",
                    "features": ",".join(FEATURES_COLS),
                    "version_features": "n/a",
                },
                {METRICA_BASE: sil, METRICA_BUSQUEDA: db},
                modelo,
            )
        # En Ej1 seleccionamos el k con mayor Silhouette
        mejor_k = max(resultados, key=resultados.get)
        mejor_modelo = evaluaciones[mejor_k][0]
        # Mostramos los Silhouette y los tamaños de cada cluster del mejor modelo
        self.view.mostrar_resultados_k(resultados, mejor_k)
        self.console.mostrar_dataframe(
            self.clustering.tamanos_clusters(mejor_modelo.transform(df)),
            num_filas=mejor_k,
        )

    def ejecutar_ej2(self):
        """Ej2: busca automáticamente el mejor k para BBVA con Hyperopt (Davies-Bouldin) y MLflow."""
        # Cargamos el mismo dataset de BBVA.MC
        df = self._features(TICKER_EJ1)
        # Hyperopt ejecuta MAX_EVALS=10 intentos en el experimento "kmeans_BBVA"
        mejor = self.search.buscar_k(df, nombre_experimento("kmeans", TICKER_EJ1), TICKER_EJ1, FEATURES_COLS)
        # Mostramos el k ganador y la explicación de ambas semillas
        self.view.mostrar_k_hyperopt(mejor["k"])
        self.view.mostrar_explicacion_seeds()

    def ejecutar_ej3(self):
        """Ej3: consulta MLflow y lista todas las runs de Ej2 ordenadas por Davies-Bouldin."""
        # Recuperamos el DataFrame de pandas con todas las runs ordenadas ascendentemente
        runs = self.tracker.runs_ordenadas(nombre_experimento("kmeans", TICKER_EJ1), METRICA_BUSQUEDA)
        self.view.mostrar_runs(runs, METRICA_BUSQUEDA)

    def ejecutar_ej4(self):
        """Ej4: versiona features en el Feature Store, reentrena con el mejor k y verifica determinismo."""
        # Recuperamos el mejor k directamente de MLflow (Ej2) para no fijarlo a mano
        mejor = self.tracker.mejor_run(nombre_experimento("kmeans", TICKER_EJ1), METRICA_BUSQUEDA)
        if mejor is None:
            raise RuntimeError("No existen runs en MLflow para obtener el mejor k (ejecuta Ej2 primero).")
        # params.k llega como cadena desde pandas/MLflow (p. ej. "6")
        k = int(float(mejor["params.k"]))
        df = self._features(TICKER_EJ1)
        # Guardamos la versión 1 de las features en Delta Lake y la volvemos a leer
        self.feature_store.guardar_version(df, VERSION_FEATURES)
        recuperadas = self.feature_store.leer_version(VERSION_FEATURES)
        # Reproducibilidad: guardar las features versionadas congela exactamente los datos de entrada;
        # junto con la seed fija del modelo, el entrenamiento es determinista aunque cambien la gold o el código.
        modelo_orig, _, db_orig = self.clustering.evaluar_k(df, k, FEATURES_COLS)
        modelo_reent, _, db_reent = self.clustering.evaluar_k(recuperadas, k, FEATURES_COLS)
        # Comparamos día a día las etiquetas asignadas por ambos modelos
        asig_orig = self.clustering.asignaciones(modelo_orig, df)
        asig_reent = self.clustering.asignaciones(modelo_reent, recuperadas)
        self.view.mostrar_reproducibilidad(
            k,
            asig_orig == asig_reent,
            db_orig,
            db_reent,
            METRICA_BUSQUEDA,
            VERSION_FEATURES,
        )
        self.view.mostrar_justificacion_reproducibilidad()

    def ejecutar_ej5(self):
        """Ej5: repite la búsqueda en otra empresa (SAN.MC) en un experimento separado y compara."""
        df = self._features(TICKER_EJ5)
        # Separar experimentos (kmeans_BBVA vs kmeans_SAN) aísla los runs por empresa y permite
        # comparar el mismo algoritmo sobre distintos conjuntos de datos bajo idénticas métricas.
        self.search.buscar_k(df, nombre_experimento("kmeans", TICKER_EJ5), TICKER_EJ5, FEATURES_COLS)
        # Listamos los experimentos KMeans registrados hasta ahora y consultamos la mejor run de cada uno
        experimentos = self.tracker.listar_experimentos("kmeans_")
        mejores = {e: self.tracker.mejor_run(e, METRICA_BUSQUEDA) for e in experimentos}
        self.view.mostrar_experimentos(experimentos, mejores, METRICA_BUSQUEDA)
        self.view.mostrar_justificacion_experimentos()

    # --- Clase 2 (Ej6 - Ej9) ---

    def ejecutar_ej6(self):
        """Ej6: calcula variables derivadas y la matriz de correlación de Pearson sobre gold."""
        # Añadimos Return, RangeLow y RangeOpen a las filas de la tabla gold
        df = self.market.agregar_variables_mercado(self._leer_gold())
        # Calculamos la matriz de Pearson descartando explícitamente filas con nulos en Sentimiento
        matriz, cols, n_filas = self.market.matriz_correlacion(df, COLS_CORRELACION)
        # Imprimimos la tabla formateada (3 decimales) y el comentario basado en los valores obtenidos
        self.view.mostrar_matriz_correlacion(matriz, cols, n_filas)
        self.view.mostrar_comentario_correlacion(matriz, cols)

    def ejecutar_ej7(self):
        """Ej7: calcula la correlación diaria de Pearson entre Sentimiento y Return sin agrupar."""
        # Reutilizamos el cálculo de Return=(Close-Open)/Open sobre gold
        df = self.market.agregar_variables_mercado(self._leer_gold())
        # Calculamos stat.corr descartando explícitamente las filas con Sentimiento nulo
        r, n_usadas, n_total = self.market.correlacion_diaria(df, "Sentimiento", "Return")
        self.view.mostrar_correlacion_diaria(r, n_usadas, n_total)

    def ejecutar_ej8(self):
        """Ej8: agrupa por Sector y mes y evalúa correlación contemporánea y predictiva (mes siguiente)."""
        # Calculamos Return sobre gold y obtenemos la correlación diaria de Ej7 para comparar
        df = self.market.agregar_variables_mercado(self._leer_gold())
        r_diario, _, _ = self.market.correlacion_diaria(df, "Sentimiento", "Return")
        # Agrupamos por (Sector, Mes) generando una fila por sector-mes con RetMedioMes y SentMedioMes
        df_mensual = self.market.resumen_mensual_sector(df)
        # Mostramos una muestra de filas de la tabla agregada por sector y mes
        self.console.mostrar_dataframe(df_mensual, num_filas=10)
        # Calculamos tanto la correlación en el mismo mes como con el retorno del mes siguiente (Window lead)
        stats = self.market.correlacion_mensual_sector(df_mensual)
        self.view.mostrar_correlacion_mensual(stats, r_diario)

    def _evaluar_algoritmo_mercado(self, df_mercado: DataFrame, algoritmo: str) -> tuple:
        """Ejecuta KMeans o GMM para k=2..5, registra en MLflow y devuelve mejor predicción y resumen.

        Parámetros:
            df_mercado (DataFrame): dataset completo de mercado con ``FEATURES_MERCADO``.
            algoritmo (str): ``"kmeans"`` o ``"gmm"``.

        Devuelve:
            tuple: ``(mejor_k, predicciones_mejor, resumen_clusters)``.
        """
        # Experimento separado por algoritmo y dato: "kmeans_mercado" o "gmm_mercado"
        exp_nombre = nombre_experimento(algoritmo, DATO_MERCADO)
        # Entrenamos y evaluamos todos los valores de k en [K_MERCADO_MIN, K_MERCADO_MAX]
        ks = range(K_MERCADO_MIN, K_MERCADO_MAX + 1)
        evaluaciones = self.clustering.evaluar_ks(
            df_mercado,
            ks,
            FEATURES_MERCADO,
            SEED_MODELO,
            algoritmo=algoritmo,
        )
        # Registramos todas las runs en MLflow reutilizando ExperimentTrackerModel
        self._registrar_evaluaciones(exp_nombre, algoritmo, DATO_MERCADO, FEATURES_MERCADO, evaluaciones)
        # Elegimos el k con menor Davies-Bouldin (evaluaciones[k][2] es davies_bouldin)
        mejor_k = min(evaluaciones, key=lambda k: evaluaciones[k][2])
        mejor_modelo = evaluaciones[mejor_k][0]
        # Aplicamos el mejor modelo al dataset para obtener predicciones, tamaños, medias y pesos
        predicciones = mejor_modelo.transform(df_mercado)
        resumen = self.clustering.resumen_clusters(predicciones, FEATURES_MERCADO)
        pesos = self.clustering.pesos_gmm(mejor_modelo)
        # Mostramos resultados del algoritmo y la tabla cruzada Sector x prediction
        self.view.mostrar_resultados_mercado(algoritmo, evaluaciones, mejor_k, resumen, pesos)
        self.console.mostrar_dataframe(self.clustering.cruce_sector(predicciones, "Sector"), num_filas=20)
        return mejor_k, predicciones, resumen

    def ejecutar_ej9(self):
        """Ej9: clustering de comportamiento diario (días tranquilos vs volátiles) con KMeans y GMM."""
        # Preparamos las features no redundantes sobre todas las filas empresa-día de la capa gold
        df_mercado = self.market.preparar_features_mercado(self._leer_gold(), FEATURES_MERCADO)
        # Cacheamos el DataFrame en memoria para evitar recalcular ventanas en cada k de KMeans y GMM
        df_mercado.cache()
        try:
            n_filas = df_mercado.count()
            # Mostramos la selección de variables, el objetivo A y su utilidad práctica
            self.view.mostrar_objetivo_ej9(FEATURES_MERCADO, n_filas)
            # Evaluamos cada algoritmo definido en ALGORITMOS_MERCADO ("kmeans" y "gmm")
            resultados = {
                alg: self._evaluar_algoritmo_mercado(df_mercado, alg)
                for alg in ALGORITMOS_MERCADO
            }
            mejor_k_km, pred_km, resumen_km = resultados["kmeans"]
            mejor_k_gmm, pred_gmm, resumen_gmm = resultados["gmm"]
            # Identificamos el cluster más volátil (mayor RangeOpen medio) de cada modelo
            id_volatil_km = max(resumen_km, key=lambda c: c["RangeOpen"])["prediction"]
            id_volatil_gmm = max(resumen_gmm, key=lambda c: c["RangeOpen"])["prediction"]
            # Comparamos las particiones con ARI (simétrico) y acuerdo binario volátil vs no volátil
            comparativa = self.clustering.comparar_particiones(
                pred_km,
                pred_gmm,
                id_volatil_km,
                id_volatil_gmm,
            )
            # Imprimimos la interpretación de todos los clusters y la comparativa entre ambos modelos
            self.view.mostrar_interpretacion_ej9(
                mejor_k_km,
                resumen_km,
                mejor_k_gmm,
                resumen_gmm,
                comparativa,
            )
        finally:
            # Liberamos el caché de Spark aunque ocurra una excepción
            df_mercado.unpersist()
