"""Configuración de la Práctica 3: semillas, columnas de features y espacio de búsqueda."""
import logging
import os
import random
import warnings

# Desactiva mensajes de sugerencia de agente en MLflow antes de importar la librería
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
# Permite usar el backend de sistema de archivos local (carpeta mlruns/) en MLflow
os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")
# Evita advertencias de GitPython si no hay repositorio o binario git accesible
os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")


def silenciar_ruido():
    """Silencia warnings y logs INFO de librerías externas sin ocultar errores reales."""
    # Ignora warnings no críticos (p. ej. avisos de deprecación de dependencias internas)
    warnings.filterwarnings("ignore")
    # Sube el umbral de logging a ERROR en librerías muy verbosas al arrancar
    for nombre in ("mlflow", "mlflow.tracking.fluent", "alembic", "hyperopt", "py4j", "urllib3", "git"):
        logging.getLogger(nombre).setLevel(logging.ERROR)


# Aplicamos el filtrado de logs antes de importar numpy y hyperopt
silenciar_ruido()

import numpy as np
from hyperopt import hp

# Semilla del modelo (KMeans/GMM): fija la inicialización aleatoria de centroides o gaussianas
SEED_MODELO = 42
# Semilla de Hyperopt: fija qué secuencia de combinaciones k propone el algoritmo TPE
SEED_HYPEROPT = 42

# Columnas de entrada usadas en los ejercicios de la Clase 1 (precio apertura y cierre)
FEATURES_COLS = ["Open", "Close"]
# Empresa de referencia para los ejercicios Ej1 a Ej4
TICKER_EJ1 = "BBVA.MC"
# Segunda empresa usada en Ej5 para comparar experimentos en MLflow
TICKER_EJ5 = "SAN.MC"

# Rango mínimo y máximo de clusters k probados en la Clase 1 (5 valores: 2, 3, 4, 5, 6)
K_MIN, K_MAX = 2, 6
# Número máximo de evaluaciones que ejecuta Hyperopt en Ej2 y Ej5
MAX_EVALS = 10

# Métrica principal de optimización en Ej2/Ej3/Ej5/Ej9 (Davies-Bouldin: menor valor es mejor)
METRICA_BUSQUEDA = "davies_bouldin"
# Métrica base usada en Ej1 y registrada como secundaria (Silhouette: mayor valor es mejor)
METRICA_BASE = "silhouette"

# Versión inicial de features guardada en el Feature Store en Ej4
VERSION_FEATURES = 1

# Lista completa de variables analizadas en la matriz de correlación de Pearson (Ej6)
COLS_CORRELACION = [
    "Open",
    "High",
    "Low",
    "Close",
    "Volume",
    "Return",
    "RangeLow",
    "RangeOpen",
    "Sentimiento",
]
# Subconjunto no redundante de features para clustering de comportamiento diario (Ej9)
FEATURES_MERCADO = ["Return", "RangeOpen", "LogVolumeRel"]
# Identificador de conjunto de datos usado al nombrar los experimentos globales de Ej9
DATO_MERCADO = "mercado"
# Rango de valores de k evaluados en Ej9 para KMeans y GaussianMixture (4 valores: 2, 3, 4, 5)
K_MERCADO_MIN, K_MERCADO_MAX = 2, 5
# Algoritmos no supervisados comparados en Ej9 sobre el mercado completo
ALGORITMOS_MERCADO = ("kmeans", "gmm")


def nombre_experimento(algoritmo: str, ticker: str, sufijo: str = "") -> str:
    """Construye el nombre de experimento en MLflow combinando algoritmo, dato y sufijo.

    Parámetros:
        algoritmo (str): nombre del algoritmo, p. ej. ``"kmeans"`` o ``"gmm"``.
        ticker (str): ticker o nombre del dataset, p. ej. ``"BBVA.MC"`` o ``"mercado"``.
        sufijo (str, opcional): etiqueta adicional, p. ej. ``"ej1"``.

    Devuelve:
        str: nombre normalizado del experimento, p. ej. ``"kmeans_BBVA"`` o ``"gmm_mercado"``.
    """
    # Quitamos la extensión bursátil (.MC) si es un ticker para obtener un nombre limpio
    base = f"{algoritmo}_{ticker.split('.')[0]}"
    # Añadimos el sufijo solo si se ha proporcionado
    return f"{base}_{sufijo}" if sufijo else base


def espacio_kmeans() -> dict:
    """Define el espacio de búsqueda discreto de Hyperopt para el hiperparámetro k.

    Devuelve:
        dict: diccionario con la distribución ``hp.quniform`` para ``k`` entre ``K_MIN`` y ``K_MAX``.
    """
    # Se extiende [K_MIN - 0.5, K_MAX + 0.5] porque hp.quniform redondea una uniforme continua:
    # sin este margen los extremos (2 y 6) solo tendrían la mitad de probabilidad que los interiores.
    return {"k": hp.quniform("k", K_MIN - 0.5, K_MAX + 0.5, 1)}


def fijar_semillas(seed: int = SEED_MODELO):
    """Fija las fuentes de azar de Python y NumPy para garantizar reproducibilidad.

    Parámetros:
        seed (int): semilla entera a aplicar (por defecto ``SEED_MODELO = 42``).
    """
    # Fija el generador estándar de Python
    random.seed(seed)
    # Fija el generador global de NumPy (Spark recibe su propia seed en el estimador)
    np.random.seed(seed)
