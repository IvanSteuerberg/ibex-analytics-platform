"""Pipeline de clustering no supervisado en Spark MLlib (KMeans y GaussianMixture) y evaluación."""
import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import GaussianMixture, KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from sklearn.metrics import adjusted_rand_score, davies_bouldin_score

from src.config.ml_config import FEATURES_COLS, SEED_MODELO

# Registro uniforme de estimadores soportados por el pipeline de clustering
ESTIMADORES_CLUSTERING = {
    "kmeans": KMeans,
    "gmm": GaussianMixture,
}


class ClusteringPipelineModel:
    """Encapsula el Pipeline de MLlib (VectorAssembler -> StandardScaler -> Estimador) y sus métricas."""

    def __init__(self, spark: SparkSession):
        """Inicializa el modelo de clustering con la sesión activa de Spark.

        Parámetros:
            spark (SparkSession): sesión de Spark compartida por la aplicación,
                por ejemplo ``get_spark_session()``.
        """
        # Guardamos la sesión de Spark para operaciones auxiliares sobre DataFrames
        self.spark = spark

    def cargar_features(self, df_gold: DataFrame, ticker: str, columnas: list = None) -> DataFrame:
        """Extrae de gold las features de una empresa concreta con clave (Ticker, Date).

        Parámetros:
            df_gold (DataFrame): tabla gold ``hecho_cotizacion``.
            ticker (str): identificador bursátil de la empresa, p. ej. ``"BBVA.MC"``.
            columnas (list, opcional): columnas numéricas a seleccionar; por defecto ``FEATURES_COLS``.

        Devuelve:
            DataFrame: filas de esa empresa sin nulos y ordenadas por ``Date``.
        """
        # Si no se especifican columnas, utilizamos ["Open", "Close"] de ml_config.py
        columnas = columnas or FEATURES_COLS
        # Filtramos por empresa, proyectamos clave + features, eliminamos nulos y ordenamos por fecha
        return (
            df_gold.filter(F.col("Ticker") == ticker)
            .select("Ticker", "Date", *columnas)
            .dropna()
            .orderBy("Date")
        )

    def _crear_estimador(self, algoritmo: str, k: int, seed: int):
        """Instancia el estimador de clustering de Spark MLlib según el algoritmo pedido.

        Parámetros:
            algoritmo (str): ``"kmeans"`` o ``"gmm"``.
            k (int): número de clusters o componentes gaussianas.
            seed (int): semilla aleatoria del algoritmo de Spark.

        Devuelve:
            Estimator: instancia configurada de ``KMeans`` o ``GaussianMixture``.
        """
        # Normalizamos el nombre a minúsculas y buscamos la clase en el diccionario de estimadores
        clave = algoritmo.lower()
        if clave not in ESTIMADORES_CLUSTERING:
            raise ValueError(f"Algoritmo de clustering no soportado: {algoritmo}")
        clase_estimador = ESTIMADORES_CLUSTERING[clave]
        # Tanto KMeans como GaussianMixture leen "scaled_features", escriben "prediction" y usan k y seed
        return clase_estimador(
            featuresCol="scaled_features",
            predictionCol="prediction",
            k=int(k),
            seed=seed,
        )

    def construir_pipeline(
        self,
        k: int,
        columnas: list = None,
        seed: int = SEED_MODELO,
        algoritmo: str = "kmeans",
    ) -> Pipeline:
        """Construye un Pipeline de Spark MLlib de 3 etapas: ensamblado, escalado y clustering.

        Parámetros:
            k (int): número de agrupaciones a formar (p. ej. ``3``).
            columnas (list, opcional): nombres de columnas de entrada; por defecto ``FEATURES_COLS``.
            seed (int): semilla para la inicialización del estimador (por defecto ``SEED_MODELO``).
            algoritmo (str): estimador a usar al final del pipeline (``"kmeans"`` o ``"gmm"``).

        Devuelve:
            Pipeline: pipeline sin entrenar listo para ejecutar ``.fit(df)``.
        """
        # Seleccionamos las columnas numéricas de entrada si no se pasaron explícitamente
        columnas = columnas or FEATURES_COLS
        # Etapa 1 (Transformer): combina las columnas numéricas en un único vector "features"
        assembler = VectorAssembler(inputCols=columnas, outputCol="features")
        # Etapa 2 (Estimator -> Transformer): estandariza cada dimensión a media 0 y desv. típica 1 en "scaled_features"
        scaler = StandardScaler(
            inputCol="features",
            outputCol="scaled_features",
            withMean=True,
            withStd=True,
        )
        # Etapa 3 (Estimator): entrena KMeans o GaussianMixture sobre el vector estandarizado "scaled_features"
        estimador = self._crear_estimador(algoritmo, k, seed)
        # Encadenamos las tres etapas en orden secuencial dentro del Pipeline de MLlib
        return Pipeline(stages=[assembler, scaler, estimador])

    def entrenar(
        self,
        df: DataFrame,
        k: int,
        columnas: list = None,
        seed: int = SEED_MODELO,
        algoritmo: str = "kmeans",
    ) -> PipelineModel:
        """Construye y ajusta el pipeline sobre el DataFrame de entrada.

        Parámetros:
            df (DataFrame): datos de entrenamiento que contienen las columnas indicadas.
            k (int): número de clusters o componentes.
            columnas (list, opcional): columnas de entrada; por defecto ``FEATURES_COLS``.
            seed (int): semilla del estimador.
            algoritmo (str): ``"kmeans"`` o ``"gmm"``.

        Devuelve:
            PipelineModel: modelo entrenado (incluye VectorAssembler, StandardScalerModel y modelo final).
        """
        # .fit() ajusta el StandardScaler (calcula media y std) y entrena el estimador sobre esos datos
        return self.construir_pipeline(k, columnas, seed, algoritmo).fit(df)

    def silhouette(self, predicciones: DataFrame) -> float:
        """Calcula el coeficiente Silhouette sobre los vectores escalados y las predicciones.

        Parámetros:
            predicciones (DataFrame): resultado de ``modelo.transform(df)`` con ``scaled_features``
                y ``prediction``.

        Devuelve:
            float: puntuación Silhouette en ``[-1, 1]`` (mayor es mejor); devuelve ``-1.0`` si hay menos de 2 clusters.
        """
        # ClusteringEvaluator falla en Spark si todos los puntos caen en un único cluster
        if predicciones.select("prediction").distinct().limit(2).count() < 2:
            return -1.0
        # Evaluador nativo de Spark MLlib que mide cohesión intra-cluster frente a separación inter-cluster
        evaluador = ClusteringEvaluator(
            featuresCol="scaled_features",
            predictionCol="prediction",
            metricName="silhouette",
        )
        return float(evaluador.evaluate(predicciones))

    def davies_bouldin(self, predicciones: DataFrame) -> float:
        """Calcula el índice Davies-Bouldin (menor es mejor) usando scikit-learn.

        Spark MLlib no incluye Davies-Bouldin de forma nativa, por lo que se recogen
        ``scaled_features`` y ``prediction`` en memoria.

        Parámetros:
            predicciones (DataFrame): DataFrame transformado con ``scaled_features`` y ``prediction``.

        Devuelve:
            float: índice Davies-Bouldin (>= 0, menor indica clusters más compactos y separados);
                ``inf`` si hay menos de 2 clusters distintos.
        """
        # Recogemos las columnas necesarias al driver como lista de Row
        filas = predicciones.select("scaled_features", "prediction").collect()
        # Convertimos cada DenseVector/SparseVector de Spark en una fila de matriz NumPy 2D
        x = np.array([f["scaled_features"].toArray() for f in filas])
        # Vector 1D con la etiqueta de cluster asignada a cada fila
        y = np.array([f["prediction"] for f in filas])
        # Davies-Bouldin requiere al menos 2 clusters distintos para comparar distancias entre centroides
        if len(set(y)) < 2:
            return float("inf")
        return float(davies_bouldin_score(x, y))

    def evaluar_k(
        self,
        df: DataFrame,
        k: int,
        columnas: list = None,
        seed: int = SEED_MODELO,
        algoritmo: str = "kmeans",
    ) -> tuple:
        """Entrena el pipeline para un valor concreto de k y calcula Silhouette y Davies-Bouldin.

        Parámetros:
            df (DataFrame): DataFrame de entrada.
            k (int): número de clusters.
            columnas (list, opcional): columnas de features; por defecto ``FEATURES_COLS``.
            seed (int): semilla del estimador.
            algoritmo (str): ``"kmeans"`` o ``"gmm"``.

        Devuelve:
            tuple: ``(modelo, silhouette, davies_bouldin)``.
        """
        # Entrenamos el pipeline completo para este k
        modelo = self.entrenar(df, k, columnas, seed, algoritmo)
        # Generamos la columna scaled_features y la columna prediction aplicando el PipelineModel
        pred = modelo.transform(df)
        # Devolvemos el modelo entrenado junto con ambas métricas de evaluación
        return modelo, self.silhouette(pred), self.davies_bouldin(pred)

    def evaluar_ks(
        self,
        df: DataFrame,
        ks: range,
        columnas: list = None,
        seed: int = SEED_MODELO,
        algoritmo: str = "kmeans",
    ) -> dict:
        """Entrena y evalúa el pipeline para todos los valores de k en un rango.

        Parámetros:
            df (DataFrame): DataFrame de entrada.
            ks (range): secuencia de valores enteros de k (p. ej. ``range(2, 7)``).
            columnas (list, opcional): columnas de features.
            seed (int): semilla del estimador.
            algoritmo (str): ``"kmeans"`` o ``"gmm"``.

        Devuelve:
            dict: mapa ``{k: (modelo, silhouette, davies_bouldin)}``.
        """
        # Iteramos sobre cada k evaluando el pipeline con la misma semilla y columnas
        return {k: self.evaluar_k(df, k, columnas, seed, algoritmo) for k in ks}

    def tamanos_clusters(self, predicciones: DataFrame) -> DataFrame:
        """Cuenta cuántas filas pertenecen a cada cluster predicho.

        Parámetros:
            predicciones (DataFrame): resultado de ``modelo.transform(df)``.

        Devuelve:
            DataFrame: tabla ordenada con columnas ``prediction`` y ``count``.
        """
        # Agrupamos por identificador de cluster y ordenamos ascendentemente por prediction
        return predicciones.groupBy("prediction").count().orderBy("prediction")

    def asignaciones(self, modelo: PipelineModel, df: DataFrame) -> list:
        """Devuelve la lista ordenada por fecha del cluster asignado a cada día.

        Parámetros:
            modelo (PipelineModel): pipeline entrenado.
            df (DataFrame): datos con columna ``Date``.

        Devuelve:
            list: lista de enteros con la predicción de cada día ordenada cronológicamente.
        """
        # Ordenamos por Date antes de recoger para que la comparación elemento a elemento sea exacta
        return [f["prediction"] for f in modelo.transform(df).orderBy("Date").select("prediction").collect()]

    def resumen_clusters(self, predicciones: DataFrame, columnas: list) -> list:
        """Calcula tamaño y media de cada feature por cluster para interpretarlos.

        Parámetros:
            predicciones (DataFrame): DataFrame devuelto por ``modelo.transform(df)``.
            columnas (list): nombres de las columnas numéricas promediadas.

        Devuelve:
            list[dict]: lista de diccionarios ordenada por ``prediction`` con ``prediction``,
                ``count`` y la media de cada columna en ``columnas``.
        """
        # Construimos las expresiones de agregación: conteo de filas y media de cada feature
        agregaciones = [F.count("*").alias("count")] + [F.avg(c).alias(c) for c in columnas]
        # Ejecutamos la agrupación en Spark ordenada por id de cluster
        filas = predicciones.groupBy("prediction").agg(*agregaciones).orderBy("prediction").collect()
        # Convertimos cada Row en diccionario nativo de Python para pasarlo a la vista
        return [f.asDict() for f in filas]

    def pesos_gmm(self, modelo: PipelineModel) -> list:
        """Extrae los pesos de mezcla (model.weights) de un PipelineModel terminado en GaussianMixture.

        Parámetros:
            modelo (PipelineModel): pipeline cuyo último stage es un ``GaussianMixtureModel``.

        Devuelve:
            list[float]: lista de pesos de mezcla (suman 1.0), o lista vacía si no aplica.
        """
        # El último stage del PipelineModel es el modelo de clustering entrenado
        estimador_entrenado = modelo.stages[-1]
        # Solo GaussianMixtureModel expone el atributo weights (proporción a priori de cada gaussiana)
        if hasattr(estimador_entrenado, "weights"):
            return [float(w) for w in estimador_entrenado.weights]
        return []

    def cruce_sector(self, predicciones: DataFrame, col_grupo: str = "Sector") -> DataFrame:
        """Construye una tabla de contingencia entre una columna categórica y el cluster predicho.

        Parámetros:
            predicciones (DataFrame): DataFrame transformado con ``col_grupo`` y ``prediction``.
            col_grupo (str): columna categórica a cruzar (por defecto ``"Sector"``).

        Devuelve:
            DataFrame: tabla ``crosstab`` ordenada por la columna de grupo.
        """
        # crosstab nombra la primera columna como "<col_grupo>_prediction"
        return predicciones.crosstab(col_grupo, "prediction").orderBy(f"{col_grupo}_prediction")

    def comparar_particiones(
        self,
        pred_km: DataFrame,
        pred_gmm: DataFrame,
        id_volatil_km: int,
        id_volatil_gmm: int,
    ) -> dict:
        """Compara las asignaciones de KMeans y GMM con métricas simétricas e interpretables.

        Calcula el Adjusted Rand Index (ARI) de scikit-learn sobre las filas emparejadas por
        ``(Ticker, Date)``. El ARI es simétrico, invariante a permutaciones de etiquetas y
        corrige la coincidencia esperada por azar (``1.0`` indica particiones idénticas;
        ``~0.0`` indica acuerdo equivalente al azar, sin sesgo aunque ``k`` sea distinto).
        Además calcula el % de acuerdo binario al clasificar cada día como "volátil"
        (pertenecer al cluster de mayor ``RangeOpen`` medio) frente a "no volátil".

        Parámetros:
            pred_km (DataFrame): predicciones de KMeans con ``Ticker``, ``Date`` y ``prediction``.
            pred_gmm (DataFrame): predicciones de GMM con ``Ticker``, ``Date`` y ``prediction``.
            id_volatil_km (int): identificador del cluster más volátil en KMeans.
            id_volatil_gmm (int): identificador del cluster más volátil en GMM.

        Devuelve:
            dict: diccionario con ``ari`` (float) y ``coincidencia_volatil_pct`` (float).
        """
        # Cruzamos ambos modelos por la clave primaria (Ticker, Date) de la capa gold
        cruzado = (
            pred_km.select("Ticker", "Date", F.col("prediction").alias("c_km"))
            .join(
                pred_gmm.select("Ticker", "Date", F.col("prediction").alias("c_gmm")),
                on=["Ticker", "Date"],
                how="inner",
            )
        )
        # Recogemos las 19260 parejas de etiquetas en el driver para calcular ARI en scikit-learn
        filas = cruzado.select("c_km", "c_gmm").collect()
        if not filas:
            return {"ari": 0.0, "coincidencia_volatil_pct": 0.0}
        y_km = [f["c_km"] for f in filas]
        y_gmm = [f["c_gmm"] for f in filas]
        # ARI=1.0 significa partición idéntica; ARI~0.0 equivale a asignar clusters al azar
        ari = float(adjusted_rand_score(y_km, y_gmm))
        # Acuerdo binario interpretable: coincidir en marcar un día como "volátil" vs "no volátil"
        aciertos_volatil = sum(
            (c1 == id_volatil_km) == (c2 == id_volatil_gmm)
            for c1, c2 in zip(y_km, y_gmm)
        )
        coincidencia_volatil_pct = 100.0 * aciertos_volatil / len(filas)
        return {"ari": ari, "coincidencia_volatil_pct": coincidencia_volatil_pct}
