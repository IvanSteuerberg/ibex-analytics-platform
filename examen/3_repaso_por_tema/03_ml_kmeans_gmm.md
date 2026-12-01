# Bloque 3 — ML no supervisado con Spark MLlib, Hyperopt y MLflow

> **Objetivo de esta guía:** dominar de forma práctica la parte de Machine Learning no supervisado y MLOps del examen de MDAT (PySpark 4.0.1 + Delta Lake 4.0.1 + MLflow 3.18 + Hyperopt 0.3.0, en modo local y bajo arquitectura MVC). No hace falta memorizar nombres de clases ni firmas exactas (tendrás una chuleta con los nombres principales); lo importante es saber **estructurar el flujo**, **encadenar las piezas** y **razonar las decisiones** sobre los datos de la capa `gold`.

---

## Tabla de contenidos

1. [Mapa general del Bloque 3 y entorno de trabajo](#1-mapa-general-del-bloque-3-y-entorno-de-trabajo)
2. [Dónde encaja el ML en la arquitectura MVC](#2-dónde-encaja-el-ml-en-la-arquitectura-mvc)
3. [Preparación de features desde la capa Gold](#3-preparación-de-features-desde-la-capa-gold)
4. [Pipeline de Spark MLlib](#4-pipeline-de-spark-mllib)
5. [K-Means en Spark MLlib](#5-k-means-en-spark-mllib)
6. [Gaussian Mixture Model (GMM — la «capa gaussiana»)](#6-gaussian-mixture-model-gmm--la-capa-gaussiana)
7. [Reproducibilidad y semillas (Seeds)](#7-reproducibilidad-y-semillas-seeds)
8. [Optimización de hiperparámetros con Hyperopt](#8-optimización-de-hiperparámetros-con-hyperopt)
9. [Tracking de experimentos con MLflow](#9-tracking-de-experimentos-con-mlflow)
10. [Feature Store casero en Delta Lake](#10-feature-store-casero-en-delta-lake)
11. [Perfilado de clusters y exportación a Parquet para Power BI](#11-perfilado-de-clusters-y-exportación-a-parquet-para-power-bi)
12. [Receta del examen: clustering + Hyperopt + MLflow en 35 minutos](#12-receta-del-examen-clustering--hyperopt--mlflow-en-35-minutos)
13. [Errores frecuentes y cómo evitarlos](#13-errores-frecuentes-y-cómo-evitarlos)

---

## 1. Mapa general del Bloque 3 y entorno de trabajo

En el examen, el Bloque 3 parte de la tabla de hechos generada en el Bloque 1 (`data/lake/gold/hecho_cotizacion`) y construye encima un sistema **MLOps** completo para agrupamiento (*clustering*):

```mermaid
flowchart LR
    A["Capa Gold (Delta)<br/>hecho_cotizacion"] --> B["Preparación de Features<br/>filtrado + derivadas + dropna"]
    B --> C["Feature Store (Delta)<br/>columna version"]
    C --> D["Pipeline MLlib<br/>VectorAssembler → Scaler → KMeans / GMM"]
    D --> E["Evaluación<br/>Silhouette / trainingCost / AIC-BIC"]
    E --> F["Hyperopt (fmin + TPE)<br/>búsqueda de k / algoritmo"]
    F --> G["MLflow Tracking<br/>experimentos + runs + modelos"]
    G --> H["Perfilado y Export Parquet<br/>coalesce(1) → Power BI"]
```

### Versiones del entorno y diferencias clave a tener en cuenta

| Librería | Versión del entorno | Detalle importante para el examen |
| --- | --- | --- |
| `pyspark` | `4.0.1` | `KMeans`, `GaussianMixture`, `ClusteringEvaluator`, `vector_to_array` en `pyspark.ml.functions`. |
| `delta-spark` | `4.0.1` | Feature store casero en Delta (`mode("append")` + `mergeSchema` si cambian columnas entre versiones). |
| `mlflow` | `3.18.0` | `mlflow.list_experiments()` **ya no existe** → usar `mlflow.search_experiments()`. Para URI `file://` es necesario fijar `MLFLOW_ALLOW_FILE_STORE="true"` (o usar `sqlite:///mlflow.db`). |
| `hyperopt` | `0.3.0` | `hp.quniform` devuelve `float` (hacer `int(...)`); `fmin` usa `rstate=np.random.default_rng(42)`; usar `space_eval` con `hp.choice`. |
| `numpy` / `pandas` | `2.4.6` / `3.0.6` | `mlflow.search_runs()` devuelve un `pandas.DataFrame`. |

### Esquema real de la tabla `data/lake/gold/hecho_cotizacion`

Antes de elegir features conviene tener en mente las columnas disponibles en la capa `gold` del proyecto IBEX-35 (36 empresas, 535 días bursátiles por empresa, 19 260 filas en total):

| Columna | Tipo | Nulos | Uso habitual en ML |
| --- | --- | --- | --- |
| `Date` | `date` | 0 | Clave temporal (nunca entra como feature directa, sí para ordenar ventanas y unir en Power BI). |
| `Ticker` | `string` | 0 | Clave de empresa para filtrar (`"BBVA.MC"`, `"ITX.MC"`, `"SAN.MC"`, `"IBE.MC"`...). |
| `Sector` | `string` | 0 | Dimensión de contexto / agrupación. |
| `Open`, `High`, `Low`, `Close`, `Adj_Close` | `double` | 0 | Precios diarios; base para features derivadas (retorno, rango, variación intradía). |
| `Volume` | `long` | 0 | Volumen negociado (escala de millones → conviene `log1p` y escalado). |
| `Sentimiento` | `double` | 900 | Tiene nulos en las fechas sin cobertura del CSV → si se usa como feature hay que hacer `dropna`. |
| `Rango_Dia` | `double` | 0 | `High - Low` en euros. |
| `Variacion_Intradia_Pct` | `double` | 0 | `(Close - Open) / Open * 100`. |

> **Cuidado:** `Dividends` y `Stock_Splits` son casi siempre `0.0`. Nunca metas una columna constante (varianza 0) en `StandardScaler` ni en `GaussianMixture`: provocará divisiones por cero o matrices de covarianza singulares.

---

## 2. Dónde encaja el ML en la arquitectura MVC

Una norma estricta del profesor es respetar el **patrón MVC** y el principio de **responsabilidad única**, exactamente igual que en las prácticas 0 y 1:

- **Config (`src/config/`):** `spark_session.py` (sesión Spark en módulo aparte) y `paths.py` (rutas relativas centralizadas con `pathlib`, prohibidas las rutas absolutas escritas a mano).
- **Modelos (`src/models/`):** toda la lógica reutilizable (preparar features, construir pipelines, entrenar, evaluar, calcular AIC/BIC, guardar/leer feature store, configurar/consultar MLflow, perfilar y exportar). **Ningún `print()` dentro del modelo.**
- **Vistas (`src/views/`):** solo muestra resultados, tablas, métricas y reflexiones por consola (`print`, `df.show()`). **Ninguna lógica de cálculo ni entrenamiento.**
- **Controladores (`src/controllers/`):** orquesta los ejercicios llamando a los modelos y pasando los resultados a la vista.
- **Punto de entrada (`main.py`):** crea la `SparkSession`, instancia el controlador, imprime la etiqueta `# EjN` + `print("EjN")`, llama al método del controlador y cierra con `spark.stop()`.

### Estructura de carpetas recomendada

```text
proyecto/
├── main.py
├── data/
│   ├── lake/
│   │   ├── gold/hecho_cotizacion/      # Entrada (solo lectura en Bloque 3)
│   │   └── features/                   # Feature store casero (Delta con columna version)
│   └── export/
│       └── ml/                         # Predicciones en Parquet limpio para Power BI
├── mlruns/                             # Tracking local de MLflow (o mlflow.db)
└── src/
    ├── config/
    │   ├── spark_session.py            # SparkSession + Delta (ya existente)
    │   └── paths.py                    # Rutas relativas centralizadas
    ├── models/
    │   ├── ml_clustering.py            # Features, Pipelines KMeans/GMM, métricas, perfilado
    │   ├── feature_store.py            # Guardar y recuperar versiones en Delta
    │   └── mlflow_tracking.py          # Configurar URI, runs, búsqueda y carga de modelos
    ├── controllers/
    │   └── ml_controller.py            # Orquesta cada ejercicio y Hyperopt
    └── views/
        └── ml_view.py                  # Imprime tablas, métricas, runs y reflexiones
```

### Plantillas copiables de los módulos MVC

#### A. Ampliación de `src/config/paths.py`

```python
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data"
LAKE_DIR = DATA_DIR / "lake"

# Capa gold (lectura)
GOLD_PATH_HECHO = (LAKE_DIR / "gold" / "hecho_cotizacion").as_posix()

# Bloque 3: ML y MLOps (rutas relativas resueltas desde PROJECT_ROOT)
FEATURE_STORE_PATH = (LAKE_DIR / "features").as_posix()
MLRUNS_DIR = PROJECT_ROOT / "mlruns"
MLFLOW_DB_PATH = PROJECT_ROOT / "mlflow.db"
EXPORT_PATH_ML = (DATA_DIR / "export" / "ml").as_posix()
```

#### B. `src/models/ml_clustering.py`

```python
import math
import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import GaussianMixture, KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import MinMaxScaler, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


class ClusteringModel:
    """Lógica reutilizable de preparación de features, clustering (KMeans/GMM) y evaluación."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def preparar_datos_empresa(
        self, ruta_gold: str, ticker: str, columnas_feature: list[str]
    ) -> DataFrame:
        """Lee la gold Delta, filtra por Ticker, calcula derivadas y elimina nulos."""
        df = self.spark.read.format("delta").load(ruta_gold).filter(F.col("Ticker") == ticker)
        ventana = Window.partitionBy("Ticker").orderBy("Date")

        df = (
            df.withColumn("Rango_Dia_Pct", (F.col("High") - F.col("Low")) / F.col("Open") * 100.0)
            .withColumn(
                "Retorno_Diario_Pct",
                (F.col("Adj_Close") / F.lag("Adj_Close").over(ventana) - 1.0) * 100.0,
            )
            .withColumn("Log_Volume", F.log1p(F.col("Volume").cast("double")))
        )
        cols = list(dict.fromkeys(["Date", "Ticker"] + columnas_feature))
        return df.select(*cols).dropna(subset=columnas_feature)

    def construir_pipeline_kmeans(
        self,
        feature_cols: list[str],
        k: int = 3,
        seed: int = 42,
        escalar: bool = True,
        distance_measure: str = "euclidean",
        init_mode: str = "k-means||",
        max_iter: int = 20,
    ) -> Pipeline:
        stages = []
        if escalar:
            stages.append(VectorAssembler(inputCols=feature_cols, outputCol="features_raw", handleInvalid="skip"))
            stages.append(StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True))
        else:
            stages.append(VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip"))
        stages.append(
            KMeans(
                featuresCol="features",
                predictionCol="prediction",
                k=int(k),
                seed=int(seed),
                distanceMeasure=distance_measure,
                initMode=init_mode,
                maxIter=int(max_iter),
            )
        )
        return Pipeline(stages=stages)

    def construir_pipeline_gmm(
        self,
        feature_cols: list[str],
        k: int = 3,
        seed: int = 42,
        escalar: bool = True,
        max_iter: int = 100,
        tol: float = 0.01,
    ) -> Pipeline:
        stages = []
        if escalar:
            stages.append(VectorAssembler(inputCols=feature_cols, outputCol="features_raw", handleInvalid="skip"))
            stages.append(StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True))
        else:
            stages.append(VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip"))
        stages.append(
            GaussianMixture(
                featuresCol="features",
                predictionCol="prediction",
                probabilityCol="probability",
                k=int(k),
                seed=int(seed),
                maxIter=int(max_iter),
                tol=float(tol),
            )
        )
        return Pipeline(stages=stages)

    def evaluar_silhouette(
        self, predictions: DataFrame, distance_measure: str = "squaredEuclidean"
    ) -> float:
        """Devuelve Silhouette; si el modelo colapsó a <2 clusters devuelve -1.0 sin fallar."""
        if predictions.select("prediction").distinct().count() < 2:
            return -1.0
        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="prediction",
            metricName="silhouette",
            distanceMeasure=distance_measure,
        )
        return float(evaluator.evaluate(predictions))

    def desescalar_centroides(self, model: PipelineModel) -> list[np.ndarray]:
        """Devuelve los centroides de KMeans en las unidades originales si hubo StandardScaler."""
        centers = model.stages[-1].clusterCenters()
        if len(model.stages) >= 3 and hasattr(model.stages[1], "std"):
            sc = model.stages[1]
            std = sc.std.toArray()
            mean = sc.mean.toArray() if sc.getWithMean() else np.zeros_like(std)
            return [c * std + mean for c in centers]
        return centers

    def calcular_aic_bic_gmm(self, gmm_model, n_samples: int, n_features: int) -> tuple[int, float, float]:
        """Calcula número de parámetros libres, AIC y BIC para un GaussianMixtureModel."""
        k = gmm_model.getK()
        d = n_features
        num_params = k * d + k * (d * (d + 1) // 2) + (k - 1)
        ll = float(gmm_model.summary.logLikelihood)
        aic = 2.0 * num_params - 2.0 * ll
        bic = num_params * math.log(n_samples) - 2.0 * ll
        return num_params, aic, bic

    def expandir_probabilidades(self, df_pred: DataFrame, k: int) -> DataFrame:
        """Convierte el vector 'probability' de GMM en columnas escalares (Prob_Max, Prob_C0...)."""
        df_arr = df_pred.withColumn("_prob_arr", vector_to_array("probability"))
        df_arr = df_arr.withColumn("Prob_Max", F.array_max("_prob_arr"))
        for i in range(k):
            df_arr = df_arr.withColumn(f"Prob_C{i}", F.col("_prob_arr")[i])
        return df_arr.drop("_prob_arr")

    def perfilar_clusters(self, df_pred: DataFrame, columnas: list[str]) -> DataFrame:
        aggs = [F.count("*").alias("Dias")]
        for col in columnas:
            aggs.append(F.round(F.avg(col), 3).alias(f"Media_{col}"))
        return df_pred.groupBy("prediction").agg(*aggs).orderBy("prediction")
```

#### C. `src/models/feature_store.py`

```python
from pathlib import Path
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


class FeatureStoreModel:
    """Feature store casero sobre Delta Lake con columna explícita 'version'."""

    def __init__(self, spark: SparkSession, ruta_delta: str):
        self.spark = spark
        self.ruta_delta = ruta_delta

    def guardar_version(self, df: DataFrame, version: int):
        df_v = df.withColumn("version", F.lit(int(version)))
        writer = df_v.write.format("delta").mode("append")
        if Path(self.ruta_delta).exists():
            # Permite evolucionar el esquema si v2 añade nuevas columnas de features
            writer = writer.option("mergeSchema", "true")
        writer.save(self.ruta_delta)

    def leer_version(self, version: int) -> DataFrame:
        return (
            self.spark.read.format("delta")
            .load(self.ruta_delta)
            .filter(F.col("version") == int(version))
        )
```

#### D. `src/models/mlflow_tracking.py`

```python
import os
from pathlib import Path
import mlflow
import mlflow.spark
import pandas as pd
from pyspark.ml import PipelineModel


class MLflowTrackingModel:
    """Encapsula configuración, consulta de runs/experimentos y carga de modelos en MLflow."""

    def __init__(self, tracking_dir: Path):
        # Necesario en MLflow >= 3.18 cuando se usa el backend local file://
        os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"
        self.tracking_uri = tracking_dir.resolve().as_uri()
        mlflow.set_tracking_uri(self.tracking_uri)

    def seleccionar_experimento(self, nombre: str):
        mlflow.set_experiment(nombre)

    def listar_experimentos(self) -> list:
        """Usa search_experiments() porque list_experiments() desapareció en MLflow 2+."""
        return [e for e in mlflow.search_experiments() if e.name != "Default"]

    def obtener_runs_ordenadas(
        self, nombre_experimento: str, metrica: str = "metrics.silhouette", ascendente: bool = False
    ) -> pd.DataFrame:
        exp = mlflow.get_experiment_by_name(nombre_experimento)
        if exp is None:
            return pd.DataFrame()
        runs_df = mlflow.search_runs(experiment_ids=[exp.experiment_id])
        if runs_df.empty or metrica not in runs_df.columns:
            return runs_df
        # Descarta runs padre (o fallidas) que no tengan esa métrica
        return runs_df.dropna(subset=[metrica]).sort_values(by=metrica, ascending=ascendente)

    def cargar_modelo(self, run_id: str, artifact_path: str = "model") -> PipelineModel:
        return mlflow.spark.load_model(f"runs:/{run_id}/{artifact_path}")
```

#### E. `src/views/ml_view.py` y `src/controllers/ml_controller.py`

```python
# src/views/ml_view.py
from pyspark.sql import DataFrame
import pandas as pd


class MLView:
    """Vista exclusiva para imprimir resultados de ML y reflexiones por consola."""

    @staticmethod
    def mostrar_dataframe(df: DataFrame, num_filas: int = 10, truncar: bool = False):
        df.show(num_filas, truncate=truncar)

    @staticmethod
    def mostrar_resumen_kmeans(k: int, sizes: list[int], silhouette: float, cost: float):
        print(f"KMeans (k={k}) | tamaños={sizes} | silhouette={silhouette:.4f} | trainingCost={cost:.2f}")

    @staticmethod
    def mostrar_runs(runs_df: pd.DataFrame, col_metrica: str, cols_param: list[str]):
        for _, row in runs_df.iterrows():
            params_txt = ", ".join(f"{c.replace('params.', '')}={row.get(c)}" for c in cols_param)
            print(f"Run ID: {row['run_id']} | {params_txt} | {col_metrica}: {row[col_metrica]:.4f}")

    @staticmethod
    def mostrar_texto(texto: str):
        print(texto)
```

```python
# src/controllers/ml_controller.py (esqueleto)
import random
import numpy as np
from pyspark.sql import SparkSession
from src.config.paths import FEATURE_STORE_PATH, GOLD_PATH_HECHO, MLRUNS_DIR
from src.models.feature_store import FeatureStoreModel
from src.models.ml_clustering import ClusteringModel
from src.models.mlflow_tracking import MLflowTrackingModel
from src.views.ml_view import MLView


class MLController:
    def __init__(self, spark: SparkSession, seed: int = 42):
        self.spark = spark
        self.seed = seed
        random.seed(seed)
        np.random.seed(seed)
        self.clustering = ClusteringModel(spark)
        self.feature_store = FeatureStoreModel(spark, FEATURE_STORE_PATH)
        self.tracker = MLflowTrackingModel(MLRUNS_DIR)
        self.view = MLView()
```

---

## 3. Preparación de features desde la capa Gold

Los algoritmos de Spark MLlib **no reciben columnas sueltas** (`Open`, `Close`, `Volume`), sino **una única columna de tipo `Vector`** (`VectorUDT`). Preparar bien los datos antes de entrenar evita el 80 % de los errores en el examen.

### 3.1 Lectura, filtrado, features derivadas y limpieza de nulos

```python
from pyspark.sql import Window, functions as F

# 1. Leer la capa gold (Delta o Parquet)
df_gold = spark.read.format("delta").load("data/lake/gold/hecho_cotizacion")
# Si te piden leer el export Parquet:
# df_gold = spark.read.parquet("data/export/gold/hecho_cotizacion")

# 2. Filtrar una empresa concreta
df_bbva = df_gold.filter(F.col("Ticker") == "BBVA.MC")

# 3. Features derivadas habituales en datos bursátiles
ventana = Window.partitionBy("Ticker").orderBy("Date")
df_feat = (
    df_bbva
    # Retorno diario (% respecto al cierre ajustado anterior) -> genera 1 NULL en el primer día
    .withColumn("Retorno_Diario_Pct", (F.col("Adj_Close") / F.lag("Adj_Close").over(ventana) - 1.0) * 100.0)
    # Rango porcentual del día (volatilidad intradía relativa al precio de apertura)
    .withColumn("Rango_Dia_Pct", (F.col("High") - F.col("Low")) / F.col("Open") * 100.0)
    # Variación intradía (% de subida/bajada entre apertura y cierre)
    .withColumn("Variacion_Intradia_Pct", (F.col("Close") - F.col("Open")) / F.col("Open") * 100.0)
    # Logaritmo del volumen (reduce la asimetría extrema de picos de negociación)
    .withColumn("Log_Volume", F.log1p(F.col("Volume").cast("double")))
)

# 4. Seleccionar columnas clave + features y eliminar filas con nulos en las features
feature_cols = ["Retorno_Diario_Pct", "Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
df_limpio = df_feat.select("Date", "Ticker", *feature_cols).dropna(subset=feature_cols)
```

> **Cuidado:** `F.lag(...)` siempre produce `NULL` en la primera fila de cada empresa, y la columna `Sentimiento` tiene `NULL` en los días sin datos del CSV. Si no limpias esos nulos con `dropna(subset=feature_cols)` (o `handleInvalid="skip"` en `VectorAssembler`), el ensamblador lanzará `SparkException: Values to assemble cannot be null`.

### 3.2 `VectorAssembler`

Combina varias columnas numéricas (`int`, `long`, `float`, `double`) en una sola columna vectorial:

```python
from pyspark.ml.feature import VectorAssembler

assembler = VectorAssembler(
    inputCols=["Open", "Close"],
    outputCol="features_raw",
    handleInvalid="skip",   # "error" (defecto), "skip" (descarta fila con null/NaN), "keep"
)
```

| `handleInvalid` | Comportamiento | Cuándo usarlo |
| --- | --- | --- |
| `"error"` (defecto) | Lanza excepción si aparece `null` o `NaN`. | Cuando ya limpiaste con `dropna()` y quieres detectar fallos de datos. |
| `"skip"` | Elimina silenciosamente las filas con `null` o `NaN`. | Muy cómodo en pipelines de examen como red de seguridad adicional. |
| `"keep"` | Conserva la fila poniendo `NaN` en el vector. | **Evítalo** con KMeans/GMM: el estimador fallará al calcular distancias con `NaN`. |

### 3.3 Escaladores: `StandardScaler` y `MinMaxScaler`

Los métodos basados en distancia euclídea (K-Means) o covarianzas (GMM) son **muy sensibles a la escala**. Si mezclas `Open` (~16 €) con `Volume` (~10 000 000 acciones), la distancia entre dos días viene dominada al 99.9999 % por `Volume` y `Open` queda totalmente ignorado.

```python
from pyspark.ml.feature import StandardScaler, MinMaxScaler

# Estandarización Z-score: (x - media) / desviación_típica
scaler = StandardScaler(
    inputCol="features_raw",
    outputCol="features",
    withMean=True,   # ¡ATENCIÓN! Por defecto es False en Spark
    withStd=True,    # Por defecto es True
)

# Normalización a rango [0, 1] (útil si quieres preservar rangos acotados)
minmax = MinMaxScaler(
    inputCol="features_raw",
    outputCol="features",
    min=0.0,
    max=1.0,
)
```

> **Cuidado:** en PySpark, `StandardScaler` tiene **`withMean=False` por defecto** (para no romper matrices dispersas *sparse*). Para datasets tabulares densos como el IBEX-35, pasa siempre **`withMean=True, withStd=True`** para centrar cada variable en media 0 y desviación típica 1.

#### Ejemplo real verificado sobre `BBVA.MC` (`Open` + `Volume`, $k=3$)

| Configuración | Tamaños de cluster | Qué aprende realmente el modelo |
| --- | --- | --- |
| **Sin escalar** (`Open` en € y `Volume` en millones) | `[484, 45, 6]` | Solo corta por `Volume` (~8.3M / ~24.7M / ~69.6M). Aunque la Silhouette sea `0.9056`, el precio `Open` se ignora por completo. |
| **Con `StandardScaler(withMean=True, withStd=True)`** | `[258, 260, 17]` | Separa días de precio bajo (~12.4 €), días de precio alto (~20.9 €) y 17 días con volumen extremo (~47.4M). |

> **Truco:** una Silhouette más alta **sin escalar** NO significa un modelo mejor; suele significar que una sola variable con escala gigantesca aplastó a todas las demás y el algoritmo simplemente hizo cortes 1D sobre ella.

---

## 4. Pipeline de Spark MLlib

Un `Pipeline` encadena en orden las etapas de preprocesado y modelado para que **exactamente las mismas transformaciones** (incluidas la media y desviación típicas aprendidas en entrenamiento) se apliquen de forma atómica al hacer `.fit()` y `.transform()`.

### 4.1 `Transformer` vs `Estimator` vs `PipelineModel`

| Concepto | Método principal | ¿Aprende parámetros de los datos? | Ejemplos en el Bloque 3 |
| --- | --- | --- | --- |
| **Transformer** | `.transform(df) -> df` | No (regla fija o modelo ya entrenado). | `VectorAssembler`, `StandardScalerModel`, `KMeansModel`, `GaussianMixtureModel`, `PipelineModel`. |
| **Estimator** | `.fit(df) -> Transformer` | Sí (calcula medias, centroides, covarianzas...). | `StandardScaler`, `MinMaxScaler`, `KMeans`, `GaussianMixture`, `Pipeline`. |
| **PipelineModel** | `.transform(df) -> df` | Es el resultado de `pipeline.fit(df)`. | Encapsula todos los `Transformer` entrenados y se puede guardar/cargar en MLflow. |

> **Cuidado:** el enunciado de Práctica 4 menciona coloquialmente `StandardScaler` entre los ejemplos de transformadores, pero técnicamente en Spark MLlib `StandardScaler` es un **Estimator** (necesita `.fit()` para calcular `mean` y `std`) que produce un `StandardScalerModel` (que sí es **Transformer**). Un `Pipeline` lo gestiona automáticamente: llama a `.transform()` en los `Transformer` y a `.fit()` + `.transform()` en los `Estimator`.

### 4.2 Construir, entrenar e inspeccionar un `PipelineModel`

```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans

assembler = VectorAssembler(inputCols=["Open", "Close"], outputCol="features_raw", handleInvalid="skip")
scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)
kmeans = KMeans(featuresCol="features", predictionCol="prediction", k=3, seed=42)

pipeline = Pipeline(stages=[assembler, scaler, kmeans])

# Entrena todo el flujo en una sola llamada
model = pipeline.fit(df_bbva)           # devuelve un PipelineModel
predictions = model.transform(df_bbva)  # añade features_raw, features y prediction
```

### 4.3 Acceder a las etapas internas (`model.stages`) y desescalar centroides

`model.stages` es una lista de Python con el mismo orden que pasaste a `Pipeline(stages=[...])`:

- `model.stages[0]` → `VectorAssembler`
- `model.stages[1]` → `StandardScalerModel` (tiene `.mean` y `.std`, ambos `DenseVector`)
- `model.stages[-1]` → `KMeansModel` o `GaussianMixtureModel`

```python
import numpy as np

scaler_model = model.stages[1]
kmeans_model = model.stages[-1]

# 1. Métricas de entrenamiento (disponibles justo tras .fit())
print("¿Tiene summary?:", kmeans_model.hasSummary)          # True
print("Tamaños:", kmeans_model.summary.clusterSizes)        # p. ej. [119, 214, 202]
print("Coste (WSSSE):", kmeans_model.summary.trainingCost)  # p. ej. 115.1360
print("Iteraciones:", kmeans_model.summary.numIter)         # p. ej. 4

# 2. Centroides en espacio escalado (unidades Z-score)
centroides_escalados = kmeans_model.clusterCenters()

# 3. Desescalar centroides a euros originales: x = z * std + mean
std = scaler_model.std.toArray()
mean = scaler_model.mean.toArray() if scaler_model.getWithMean() else np.zeros_like(std)
centroides_originales = [c * std + mean for c in centroides_escalados]
# Ejemplo real BBVA: [[23.18, 23.21], [11.44, 11.47], [18.16, 18.19]]
```

> **Cuidado:** `kmeans_model.hasSummary` es `True` inmediatamente después de `pipeline.fit(df)`, pero pasa a ser **`False`** si cargas el modelo desde disco o MLflow (`mlflow.spark.load_model`). Si intentas acceder a `model.stages[-1].summary` tras recargarlo, Spark lanzará `RuntimeError`. Calcula y registra `trainingCost`, `clusterSizes` o `logLikelihood` justo después del `.fit()`.

---

## 5. K-Means en Spark MLlib

K-Means particiona los datos en $k$ grupos alrededor de $k$ **centroides** (la media de cada cluster), minimizando la suma de distancias cuadráticas de cada punto a su centroide asignado (**dispersión intraclúster / inercia / WSSSE**).

### 5.1 Parámetros principales de `KMeans`

```python
from pyspark.ml.clustering import KMeans

kmeans = KMeans(
    featuresCol="features",        # Columna Vector de entrada (defecto: "features")
    predictionCol="prediction",    # Columna entera de salida 0..k-1 (defecto: "prediction")
    k=3,                           # Número de clusters (obligatorio decidirlo; defecto: 2)
    seed=42,                       # Semilla aleatoria para reproducibilidad
    maxIter=20,                    # Iteraciones máximas (defecto: 20)
    tol=1e-4,                      # Tolerancia de convergencia de los centroides
    initMode="k-means||",          # "k-means||" (versión paralela de k-means++, defecto) o "random"
    distanceMeasure="euclidean",   # "euclidean" (defecto) o "cosine"
)
```

| Parámetro | Opciones / Valores | Nota práctica |
| --- | --- | --- |
| `k` | Entero $\ge 2$ | Debe ser `int` de Python (no `float` de `hp.quniform`). |
| `seed` | Entero cualquiera | Fija la inicialización de los centroides en Spark. |
| `initMode` | `"k-means||"` / `"random"` | `"k-means||"` separa mejor los centroides iniciales y reduce mínimos locales malos. |
| `distanceMeasure` | `"euclidean"` / `"cosine"` | `"euclidean"` mide cercanía en magnitud; `"cosine"` mide ángulo (dirección del vector, útil en texto o vectores normalizados, **ojo con vectores nulos**). |
| `maxIter` | Entero (p. ej. 20–50) | Si `summary.numIter == maxIter`, el algoritmo agotó iteraciones sin converger del todo. |

### 5.2 Evaluación con `ClusteringEvaluator` (Índice de Silhouette)

El índice de Silhouette para un punto $i$ combina cohesión interna ($a_i$, distancia media a su propio cluster) y separación externa ($b_i$, distancia media al cluster vecino más próximo):

$$s_i = \frac{b_i - a_i}{\max(a_i, b_i)} \in [-1, 1]$$

```python
from pyspark.ml.evaluation import ClusteringEvaluator

evaluator = ClusteringEvaluator(
    featuresCol="features",
    predictionCol="prediction",
    metricName="silhouette",
    distanceMeasure="squaredEuclidean",  # "squaredEuclidean" (defecto) o "cosine"
)
silhouette = evaluator.evaluate(predictions)
```

| Valor de Silhouette | Interpretación |
| --- | --- |
| `0.70` a `1.00` | Estructura de clusters muy fuerte y bien separada. |
| `0.50` a `0.70` | Estructura razonable y clara. |
| `0.25` a `0.50` | Estructura débil o clusters parcialmente solapados (muy normal en datos financieros diarios). |
| `< 0.25` o negativo | Clusters muy solapados o puntos mal asignados (más cerca de otro cluster que del propio). |

> **Cuidado con los nombres de `distanceMeasure`:** en `KMeans` se escribe `"euclidean"` o `"cosine"`, mientras que en `ClusteringEvaluator` se escribe **`"squaredEuclidean"`** o `"cosine"`. Pasar `"euclidean"` a `ClusteringEvaluator` lanza `IllegalArgumentException`.

### 5.3 Método del codo (Elbow Method) con `trainingCost`

`kmeans_model.summary.trainingCost` devuelve la **inercia** (WSSSE: *Within-Set Sum of Squared Errors*). Al aumentar $k$, el coste tiende a bajar porque cada cluster es más pequeño; se busca el punto de inflexión («codo») a partir del cual añadir más clusters apenas reduce el coste.

```python
resultados_codo = []
for k in range(2, 9):
    m = clustering.construir_pipeline_kmeans(["Open", "Close"], k=k, seed=42).fit(df_bbva)
    pred = m.transform(df_bbva)
    cost = float(m.stages[-1].summary.trainingCost)
    sil = clustering.evaluar_silhouette(pred)
    resultados_codo.append((k, cost, sil, m.stages[-1].summary.clusterSizes))
```

Resultados reales sobre `BBVA.MC` (`Open`, `Close` escalados, `seed=42`):

| `k` | `trainingCost` | Reducción vs anterior | Silhouette | Interpretación |
| --- | --- | --- | --- | --- |
| 2 | `261.52` | — | `0.8029` | Dos bloques muy gruesos (precio bajo vs alto). |
| **3** | **`115.14`** | **-56.0 %** | **`0.7942`** | **Codo muy claro**: gran caída de coste manteniendo Silhouette alta. |
| 4 | `68.24` | -40.7 % | `0.7688` | Segunda opción razonable si se busca más granularidad. |
| 5 | `34.62` | -49.3 % | `0.7967` | Segmenta en 5 franjas de precio. |
| 6 | `58.37` | +68.6 % *(mínimo local)* | `0.7162` | Ejemplo real de convergencia a un mínimo local subóptimo de K-Means. |
| 7 | `14.36` | -75.4 % | `0.8145` | Sobresegmentación (ya pierde interpretabilidad de negocio). |

> **Truco:** nunca uses `trainingCost` directamente como función de pérdida en Hyperopt sin penalización: la inercia tiende a ser mínima en el `k` más grande del espacio de búsqueda (hasta llegar a `0` si `k = n`). Para Hyperopt en K-Means usa `-silhouette`.

---

## 6. Gaussian Mixture Model (GMM — la «capa gaussiana»)

Mientras K-Means asigna cada día a un único centroide mediante fronteras esféricas, **Gaussian Mixture Model (GMM)** asume que los datos fueron generados por una mezcla ponderada de $k$ distribuciones normales multivariantes (gaussianas), cada una definida por:

- **Peso ($\pi_j$):** proporción esperada de datos en la componente $j$ ($\sum_{j=1}^k \pi_j = 1$).
- **Media ($\mu_j$):** vector centroide de dimensión $d$.
- **Matriz de covarianza ($\Sigma_j$):** matriz simétrica $d \times d$ que define el tamaño y la orientación elíptica del cluster.

El ajuste se realiza mediante el algoritmo **EM (*Expectation-Maximization*)**:
1. **Inicialización:** pesos uniformes y parámetros iniciales (con `seed`).
2. **Paso E (*Expectation*):** calcula la probabilidad posterior («responsabilidad») de que cada punto pertenezca a cada gaussiana.
3. **Paso M (*Maximization*):** recalcula $\mu_j$, $\Sigma_j$ y $\pi_j$ ponderando los puntos por esas probabilidades.
4. Repite pasos E y M hasta que la mejora de `logLikelihood` sea menor que `tol` o se alcance `maxIter`.

### 6.1 Parámetros de `GaussianMixture` en PySpark

```python
from pyspark.ml.clustering import GaussianMixture

gmm = GaussianMixture(
    featuresCol="features",        # Vector de entrada
    predictionCol="prediction",    # Cluster más probable (argmax de probability)
    probabilityCol="probability",  # Vector denso de longitud k (suma 1.0)
    k=3,                           # Número de componentes gaussianas
    seed=42,                       # Semilla aleatoria
    maxIter=100,                   # Iteraciones EM máximas (defecto: 100)
    tol=0.01,                      # Umbral de convergencia en log-verosimilitud (defecto: 0.01)
)
```

### 6.2 Atributos verificados de `GaussianMixtureModel` y `summary`

```python
model_gmm = pipeline_gmm.fit(df_bbva)
gmm_stage = model_gmm.stages[-1]

# Parámetros aprendidos del modelo
pesos = gmm_stage.weights                  # list[float], p. ej. [0.4174, 0.1081, 0.4745]
df_gaussianas = gmm_stage.gaussiansDF      # DataFrame con columnas 'mean' (vector) y 'cov' (matrix)
lista_gaussianas = gmm_stage.gaussians     # list[MultivariateGaussian] (accesible en Python)

# Resumen del entrenamiento (solo disponible tras .fit(), hasSummary == True)
ll = gmm_stage.summary.logLikelihood       # float: log-verosimilitud total del dataset
sizes = gmm_stage.summary.clusterSizes     # list[int]: nº de puntos asignados a cada componente
n_iter = gmm_stage.summary.numIter         # int: iteraciones EM ejecutadas
```

### 6.3 Cálculo manual de AIC y BIC (clave de examen)

Spark MLlib proporciona `summary.logLikelihood` ($\ell$), pero **no calcula AIC ni BIC automáticamente**. Hay que calcularlos a mano aplicando la fórmula de número de parámetros libres $p$ para una mezcla de $k$ gaussianas de **covarianza completa** en $d$ dimensiones:

$$p = \underbrace{k \cdot d}_{\text{medias } \mu_j} \;+\; \underbrace{k \cdot \frac{d(d + 1)}{2}}_{\text{covarianzas simétricas } \Sigma_j} \;+\; \underbrace{(k - 1)}_{\text{pesos independientes } \pi_j}$$

Con $p$, el número de filas $n$ y $\ell = \text{summary.logLikelihood}$:

$$\text{AIC} = 2p - 2\ell \qquad\qquad \text{BIC} = p \cdot \ln(n) - 2\ell$$

> **Regla de oro:** tanto en **AIC** como en **BIC**, **CUANTO MENOR, MEJOR**. Ambos equilibran bondad de ajuste ($-2\ell$, que baja al añadir clusters) contra complejidad del modelo (penalización proporcional a $p$). Como $\ln(n) > 2$ para $n \ge 8$, **BIC penaliza más la complejidad** y suele elegir modelos más parsimoniosos y estables que AIC.

#### Tabla de verificación rápida del número de parámetros $p$

| Dimensiones ($d$) | $k = 2$ | $k = 3$ | $k = 4$ | $k = 5$ |
| --- | --- | --- | --- | --- |
| $d = 2$ (p. ej. `Open`, `Close`) | $2\cdot 2 + 2\cdot 3 + 1 = 11$ | $3\cdot 2 + 3\cdot 3 + 2 = 17$ | $23$ | $29$ |
| $d = 3$ (p. ej. `Var_Intradia`, `Rango_Pct`, `Log_Vol`) | $2\cdot 3 + 2\cdot 6 + 1 = 19$ | $3\cdot 3 + 3\cdot 6 + 2 = 29$ | $39$ | $49$ |
| $d = 4$ | $2\cdot 4 + 2\cdot 10 + 1 = 29$ | $3\cdot 4 + 3\cdot 10 + 2 = 44$ | $59$ | $74$ |

```python
import math

def calcular_aic_bic(gmm_stage, n_filas: int, n_features: int) -> tuple[int, float, float]:
    k = gmm_stage.getK()
    d = n_features
    p = k * d + k * (d * (d + 1) // 2) + (k - 1)
    ll = float(gmm_stage.summary.logLikelihood)
    aic = 2.0 * p - 2.0 * ll
    bic = p * math.log(n_filas) - 2.0 * ll
    return p, aic, bic
```

> **Ejemplo real verificado en `BBVA.MC`** ($n = 535$, $d = 3$: `Variacion_Intradia_Pct`, `Rango_Dia_Pct`, `Log_Volume`):
> - $k=2$: `p=19`, `AIC=3939.60`, `BIC=4020.97`
> - $k=3$: `p=29`, `AIC=3646.34`, `BIC=3770.53`
> - **$k=4$: `p=39`, `AIC=3580.72`, `BIC=3747.73`** ← mínimo claro de BIC
> - $k=5$: `p=49`, `AIC=3573.96`, `BIC=3783.79` (AIC sigue bajando ligeramente, pero BIC ya penaliza el exceso de parámetros)

### 6.4 Extraer probabilidades con `vector_to_array`

La columna `probability` es un `DenseVector` de MLlib (no indexable directamente con `F.col("probability")[0]` en SQL). Para manipularlo en PySpark (y para exportarlo a Power BI) se convierte a `array<double>` con `pyspark.ml.functions.vector_to_array`:

```python
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

pred_gmm = model_gmm.transform(df_bbva)

pred_probs = (
    pred_gmm
    .withColumn("prob_arr", vector_to_array("probability"))
    .withColumn("Prob_Max", F.array_max("prob_arr"))        # Confianza de la asignación
    .withColumn("Prob_C0", F.col("prob_arr")[0])
    .withColumn("Prob_C1", F.col("prob_arr")[1])
    .withColumn("Prob_C2", F.col("prob_arr")[2])
    .drop("prob_arr")
)

# Detectar sesiones ambiguas / fronterizas entre dos regímenes (Prob_Max < 0.70)
dias_ambiguos = pred_probs.filter(F.col("Prob_Max") < 0.70).orderBy("Prob_Max")
```

### 6.5 Comparativa: K-Means vs Gaussian Mixture (y nota sobre DBSCAN)

| Criterio | K-Means | Gaussian Mixture (GMM) | DBSCAN *(solo teoría / sklearn)* |
| --- | --- | --- | --- |
| **Tipo de asignación** | Dura (*hard*): cada fila pertenece 100 % a 1 cluster. | Blanda (*soft*): vector de probabilidades que suma 1. | Dura + etiqueta `-1` para ruido / outliers. |
| **Forma de los clusters** | Esférica y de tamaño similar (distancia euclídea al centroide). | Elíptica, distintos tamaños y orientaciones (matriz de covarianza $\Sigma_j$). | Formas arbitrarias (lunas, anillos, densidades conectadas). |
| **¿Requiere fijar `k`?** | Sí (`k`). | Sí (`k`). | No (requiere $\varepsilon$ y $M$ mínimo de puntos). |
| **Métrica principal de selección** | Silhouette (`ClusteringEvaluator`) + método del codo (`trainingCost`). | **AIC / BIC** (usando `summary.logLikelihood`) y/o Silhouette. | Gráfica de $k$-distancias (`NearestNeighbors`) + Silhouette excluyendo ruido. |
| **Sensibilidad a outliers** | Alta (los centroides se desplazan). | Media-alta (puede absorber outliers en una componente de varianza grande). | Baja (marca puntos aislados como ruido). |
| **Soporte en Spark MLlib** | Sí (`pyspark.ml.clustering.KMeans`). | Sí (`pyspark.ml.clustering.GaussianMixture`). | **No está implementado en Spark MLlib.** |

**¿Cuándo elegir K-Means vs GMM en el examen?**
- Usa **K-Means** cuando buscas una segmentación rápida, robusta y fácil de explicar en grupos compactos (línea base) o cuando te pidan optimizar Silhouette / método del codo.
- Usa **GMM** cuando las variables están correlacionadas (elipses inclinadas, como volatilidad y volumen), los clusters se solapan o necesitas **medir la incertidumbre** (`Prob_Max`) de cada asignación.
- **Sobre DBSCAN:** aparece en la teoría de la asignatura ($\varepsilon$, $M$, puntos núcleo / borde / ruido), pero **no existe en Spark MLlib**. Si en un comentario o ejercicio te preguntan cómo aplicarlo, explica que en local sobre una tabla pequeña (como 535 días de BBVA) habría que convertir a pandas (`.toPandas()`) y usar `sklearn.cluster.DBSCAN(eps=..., min_samples=...)`, perdiendo la ejecución distribuida de Spark.

---

## 7. Reproducibilidad y semillas (Seeds)

Una pregunta clásica del profesor (Práctica 4, Ej2) pide fijar las semillas y **explicar por consola qué fija cada una**. En nuestro stack hay **tres fuentes independientes de aleatoriedad**:

| Fuente de azar | Cómo se fija | Qué controla exactamente |
| --- | --- | --- |
| **Python y NumPy** | `random.seed(42)` y `np.random.seed(42)` | Operaciones aleatorias en código Python puro, NumPy, pandas o scikit-learn. **Spark NO lee estas semillas.** |
| **Algoritmo de Spark MLlib** | `KMeans(..., seed=42)` / `GaussianMixture(..., seed=42)` | Inicialización aleatoria de centroides (`k-means||` / `random`) o de las gaussianas iniciales en la JVM de Spark. Garantiza que, dadas las mismas features, cada entrenamiento produzca exactamente el mismo modelo. |
| **Buscador de Hyperopt** | `fmin(..., rstate=np.random.default_rng(42))` | Qué secuencia de combinaciones de hiperparámetros propone el algoritmo TPE en cada iteración (`max_evals`). Sin `rstate`, cada ejecución de `fmin` explora candidatos distintos. |

```python
import random
import numpy as np

SEED = 42
random.seed(SEED)           # 1. Azar del módulo estándar de Python
np.random.seed(SEED)        # 2. Azar global de NumPy (pandas/sklearn)
# 3. En cada Estimator de Spark: KMeans(k=k, seed=SEED) / GaussianMixture(k=k, seed=SEED)
# 4. En Hyperopt: fmin(..., rstate=np.random.default_rng(SEED))
```

> **Truco para el examen (texto de reflexión listo para adaptar):**
> *«La semilla del modelo (`KMeans(seed=42)`) fija la inicialización interna de los centroides en Spark, de modo que entrenar dos veces con los mismos datos y el mismo `k` devuelve exactamente los mismos clusters. La semilla de Hyperopt (`rstate=np.random.default_rng(42)`) fija la secuencia de combinaciones de hiperparámetros que explora el optimizador TPE; sin ella, dos búsquedas con igual `max_evals` probarían valores distintos de `k`.»*

---

## 8. Optimización de hiperparámetros con Hyperopt

Hyperopt automatiza la búsqueda de hiperparámetros usando **TPE (*Tree-structured Parzen Estimator*)**, un método bayesiano que aprende de las evaluaciones anteriores para concentrar nuevas pruebas en zonas prometedoras.

### 8.1 Definir el espacio de búsqueda (`hp.*`)

| Función | Tipo que devuelve | Cuándo usarla | Ejemplo |
| --- | --- | --- | --- |
| `hp.quniform(label, low, high, q)` | `float` (¡hacer `int(...)`!) | Enteros ordinales con paso fijo (`k`, `maxIter`). | `hp.quniform("k", 2, 8, 1)` → `2.0, 3.0, ..., 8.0` |
| `hp.choice(label, options)` | Elemento de `options` dentro de `objective`, pero **índice** en `best` | Categorías sin orden o subespacios condicionales (algoritmos). | `hp.choice("init", ["k-means||", "random"])` |
| `hp.uniform(label, low, high)` | `float` continuo | Parámetros reales uniformes en `[low, high]`. | `hp.uniform("tol", 0.001, 0.05)` |
| `hp.loguniform(label, low, high)` | `float` en escala log (`exp(low)` a `exp(high)`) | Parámetros que varían en órdenes de magnitud (p. ej. `tol`). | `hp.loguniform("tol", np.log(1e-4), np.log(1e-1))` |

### 8.2 Función objetivo, `Trials` y `fmin`

**Hyperopt SIEMPRE MINIMIZA `loss`.** Por tanto:
- Si optimizas **Silhouette** (cuanto mayor, mejor) → devuelve `{"loss": -float(silhouette), "status": STATUS_OK}`.
- Si optimizas **AIC o BIC** (cuanto menor, mejor) → devuelve `{"loss": float(bic), "status": STATUS_OK}` (sin signo negativo).

```python
import mlflow
import mlflow.spark
import numpy as np
from hyperopt import STATUS_OK, Trials, fmin, hp, tpe

space = {"k": hp.quniform("k", 2, 8, 1)}

mlflow.set_experiment("kmeans_BBVA_hyperopt")

with mlflow.start_run(run_name="hyperopt_bbva_padre"):
    def objective(params):
        k_val = int(params["k"])  # ¡CRÍTICO! quniform devuelve float
        with mlflow.start_run(run_name=f"kmeans_k{k_val}", nested=True):
            try:
                pipe = clustering.construir_pipeline_kmeans(["Open", "Close"], k=k_val, seed=42)
                model = pipe.fit(df_bbva)
                pred = model.transform(df_bbva)
                sil = clustering.evaluar_silhouette(pred, distance_measure="squaredEuclidean")
                cost = float(model.stages[-1].summary.trainingCost)

                mlflow.log_params({"algoritmo": "kmeans", "k": k_val, "seed": 42})
                mlflow.log_metrics({"silhouette": sil, "training_cost": cost})
                mlflow.spark.log_model(model, artifact_path="model")

                return {"loss": -sil, "status": STATUS_OK}
            except Exception as err:
                mlflow.set_tag("error", str(err)[:200])
                # Penalización alta para que TPE descarte esta configuración sin abortar fmin
                return {"loss": 1.0, "status": STATUS_OK}

    trials = Trials()
    best = fmin(
        fn=objective,
        space=space,
        algo=tpe.suggest,
        max_evals=7,
        trials=trials,
        rstate=np.random.default_rng(42),
    )

    best_k = int(best["k"])
    best_sil = float(-min(trials.losses()))
    mlflow.log_param("best_k", best_k)
    mlflow.log_metric("best_silhouette", best_sil)
```

> **Truco:** usa `max_evals` prudente en el examen (entre `5` y `10`). Si guardas el modelo con `mlflow.spark.log_model` en cada trial, cada iteración tarda ~5–9 segundos en local; si solo registras parámetros y métricas (y guardas únicamente el mejor modelo final), tarda ~1–3 segundos por trial.

### 8.3 `space_eval` y búsqueda conjunta del algoritmo («mini-AutoML»)

Cuando `space` contiene `hp.choice`, el diccionario `best` que devuelve `fmin` guarda **el índice entero de la opción elegida**, NO el valor real. La función `space_eval(space, best)` traduce esos índices de vuelta a valores legibles.

Además, `hp.choice` permite anidar **subespacios condicionales** para que Hyperopt elija automáticamente entre **K-Means** y **GaussianMixture** (un «mini-AutoML» en local):

```python
from hyperopt import hp, fmin, tpe, Trials, STATUS_OK, space_eval

space_automl = hp.choice("modelo", [
    {
        "tipo": "kmeans",
        "k": hp.quniform("km_k", 2, 6, 1),
        "init_mode": hp.choice("km_init", ["k-means||", "random"]),
    },
    {
        "tipo": "gmm",
        "k": hp.quniform("gmm_k", 2, 5, 1),
        "tol": hp.choice("gmm_tol", [0.01, 0.001]),
    },
])

def objective_automl(params):
    tipo = params["tipo"]
    k_val = int(params["k"])
    with mlflow.start_run(run_name=f"{tipo}_k{k_val}", nested=True):
        if tipo == "kmeans":
            pipe = clustering.construir_pipeline_kmeans(
                feature_cols, k=k_val, init_mode=params["init_mode"], seed=42
            )
            mlflow.log_params({"algoritmo": "kmeans", "k": k_val, "init_mode": params["init_mode"]})
        else:
            pipe = clustering.construir_pipeline_gmm(
                feature_cols, k=k_val, tol=params["tol"], seed=42
            )
            mlflow.log_params({"algoritmo": "gmm", "k": k_val, "tol": params["tol"]})

        model = pipe.fit(df_datos)
        sil = clustering.evaluar_silhouette(model.transform(df_datos))
        mlflow.log_metric("silhouette", sil)
        return {"loss": -sil, "status": STATUS_OK}

trials = Trials()
best_raw = fmin(
    fn=objective_automl,
    space=space_automl,
    algo=tpe.suggest,
    max_evals=8,
    trials=trials,
    rstate=np.random.default_rng(42),
)

# SIN space_eval verías: {'km_init': 0, 'km_k': 2.0, 'modelo': 0}  (¡difícil de leer!)
# CON space_eval obtienes: {'tipo': 'kmeans', 'k': 2.0, 'init_mode': 'k-means||'}
best_legible = space_eval(space_automl, best_raw)
```

> **Cuidado:** las etiquetas (`label`) de todos los `hp.*` dentro de un mismo `space` deben ser **únicas**. Por eso arriba usamos `"km_k"` para K-Means y `"gmm_k"` para GMM en lugar de repetir `"k"` en ambas ramas.

---

## 9. Tracking de experimentos con MLflow

MLflow organiza el historial en dos niveles:
- **Experimento:** agrupa todas las pruebas sobre un mismo problema o dataset (p. ej. `kmeans_BBVA`, `gmm_BBVA`, `kmeans_ITX`).
- **Run:** cada entrenamiento concreto dentro de un experimento, con su `run_id`, parámetros (`params.*`), métricas (`metrics.*`), etiquetas (`tags.*`) y artefactos/modelos guardados.

### 9.1 Configurar el *tracking URI* de forma portable (Windows y Linux)

Las normas prohíben rutas absolutas escritas a mano, pero MLflow necesita una URI bien formada (`file:///...` o `sqlite:///...`). La solución portable consiste en partir de una **ruta relativa** (`Path("mlruns")`) y convertirla en tiempo de ejecución:

```python
import os
from pathlib import Path
import mlflow

# Opción A: carpeta local mlruns/ (compatible con Práctica 4 y con MLflow 3.18+)
os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"   # ¡Obligatorio en MLflow >= 3.18!
mlruns_uri = Path("mlruns").resolve().as_uri()   # Windows: file:///C:/... | Linux: file:///home/...
mlflow.set_tracking_uri(mlruns_uri)

# Opción B: base de datos SQLite local (recomendada por MLflow 3.x, no necesita variable de entorno)
# db_path = Path("mlflow.db").resolve().as_posix()
# mlflow.set_tracking_uri(f"sqlite:///{db_path}")
```

> **Cuidado (MLflow 3.18):** si utilizas `file:///...` sin fijar `os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"`, MLflow 3.18 lanza `MlflowException: The filesystem tracking backend is in maintenance mode...`. Añadiendo esa línea al inicializar el módulo `mlflow_tracking.py`, funciona tanto en MLflow 2.x como en MLflow 3.18.

### 9.2 Registrar runs, parámetros, métricas y modelos Spark

```python
import mlflow
import mlflow.spark

mlflow.set_experiment("kmeans_BBVA")

with mlflow.start_run(run_name="bbva_k3") as run:
    mlflow.log_param("k", 3)
    mlflow.log_params({"algoritmo": "kmeans", "ticker": "BBVA.MC", "seed": 42})

    mlflow.log_metric("silhouette", silhouette)
    mlflow.log_metrics({"training_cost": cost, "num_iter": num_iter})

    # Registra el PipelineModel completo (VectorAssembler + StandardScalerModel + KMeansModel)
    mlflow.spark.log_model(model, artifact_path="model")

    run_id = run.info.run_id
```

**Diferencia entre `log_model` y `save_model`:**
- `mlflow.spark.log_model(model, artifact_path="model")`: guarda el modelo **como artefacto dentro de la run activa**, vinculado a sus parámetros y métricas. Se recupera después por `run_id`.
- `mlflow.spark.save_model(model, path="modelos/bbva_k3")`: solo guarda el modelo en una carpeta del disco, sin asociarlo a ninguna run de MLflow.

### 9.3 Runs anidadas (`nested=True`)

Al usar Hyperopt, abre una **run padre** antes de `fmin(...)` y una **run hija** (`nested=True`) dentro de `objective(params)`. Así en la interfaz de MLflow verás toda la búsqueda agrupada y plegable bajo un solo árbol, en lugar de 10 runs sueltas mezcladas.

```python
with mlflow.start_run(run_name="busqueda_hyperopt"):
    # Dentro de objective(params):
    with mlflow.start_run(run_name=f"trial_k{k_val}", nested=True):
        ...
```

### 9.4 Consultar experimentos, ordenar runs y cargar el mejor modelo

```python
import mlflow
import mlflow.spark

# 1. Listar todos los experimentos (¡NO usar list_experiments(), ya no existe en MLflow 2+/3.x!)
experimentos = mlflow.search_experiments()
for exp in experimentos:
    print(exp.experiment_id, exp.name)

# 2. Recuperar todas las runs de un experimento concreto
exp = mlflow.get_experiment_by_name("kmeans_BBVA")
runs_df = mlflow.search_runs(experiment_ids=[exp.experiment_id])

# 3. Filtrar runs válidas (descarta la run padre si no tiene metrics.silhouette) y ordenar
runs_ordenadas = (
    runs_df
    .dropna(subset=["metrics.silhouette"])
    .sort_values(by="metrics.silhouette", ascending=False)
)

# 4. Mostrar tabla de resultados
for _, row in runs_ordenadas.iterrows():
    print(f"Run ID: {row['run_id']} | k={row.get('params.k')} | silhouette={row['metrics.silhouette']:.4f}")

# 5. Cargar el PipelineModel de la mejor run para inferencia
mejor_run_id = runs_ordenadas.iloc[0]["run_id"]
mejor_modelo = mlflow.spark.load_model(f"runs:/{mejor_run_id}/model")
nuevas_predicciones = mejor_modelo.transform(df_nuevos_datos)
```

### 9.5 Consultar la mejor run por experimento (multi-experimento)

```python
for exp in mlflow.search_experiments():
    if exp.name == "Default":
        continue
    runs = mlflow.search_runs(experiment_ids=[exp.experiment_id])
    if runs.empty or "metrics.silhouette" not in runs.columns:
        continue
    validas = runs.dropna(subset=["metrics.silhouette"]).sort_values(
        by="metrics.silhouette", ascending=False
    )
    if not validas.empty:
        top = validas.iloc[0]
        print(f"{exp.name} -> best run={top['run_id'][:8]} | k={top.get('params.k')} | sil={top['metrics.silhouette']:.4f}")
```

### 9.6 Lanzar la interfaz web (`mlflow ui`)

Desde el terminal del proyecto (con el entorno Conda activado):

```bash
# Si usas carpeta mlruns/ en MLflow 3.18:
MLFLOW_ALLOW_FILE_STORE=true mlflow ui --backend-store-uri file:///$(pwd)/mlruns --port 5000

# En Windows PowerShell:
# $env:MLFLOW_ALLOW_FILE_STORE="true"; mlflow ui --backend-store-uri ./mlruns --port 5000

# Si usas SQLite:
mlflow ui --backend-store-uri sqlite:///mlflow.db --port 5000
```

Luego abre `http://127.0.0.1:5000` en el navegador para comparar curvas, parámetros y artefactos.

---

## 10. Feature Store casero en Delta Lake

Si recalculas las features desde cero en cada script y mañana cambias una fórmula (por ejemplo, pasas de `Rango_Dia` en euros a `Rango_Dia_Pct` en %), ya no podrás reproducir exactamente un modelo entrenado ayer. Un **Feature Store** versiona los conjuntos de características listos para entrenar.

En local (sin Databricks Feature Store) lo implementamos como una tabla Delta en `data/lake/features` con:
- Claves de negocio (`Date`, `Ticker`)
- Columnas de features numéricas ya limpias
- Una columna explícita `version` (`1`, `2`, `3`...)

### 10.1 Guardar y recuperar versiones

```python
from pyspark.sql import functions as F

# Guardar versión 1 (Open, Close)
df_v1 = df_bbva_oc.withColumn("version", F.lit(1))
df_v1.write.format("delta").mode("append").save("data/lake/features")

# Guardar versión 2 (añade Rango_Dia, Variacion_Intradia_Pct, Log_Volume -> mergeSchema=true!)
df_v2 = df_bbva_ampliado.withColumn("version", F.lit(2))
(
    df_v2.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .save("data/lake/features")
)

# Recuperar versión 1 (las columnas que solo existen en v2 llegarán a NULL, así que selecciona las de v1)
features_v1 = (
    spark.read.format("delta")
    .load("data/lake/features")
    .filter(F.col("version") == 1)
    .select("Date", "Ticker", "Open", "Close")
)
```

> **Truco (idempotencia en Delta):** si ejecutas dos veces el código de guardar `version == 1` con `mode("append")`, duplicarías las filas de la versión 1. Si quieres poder re-ejecutar el script sin duplicar, usa `overwrite` selectivo con `replaceWhere`:
> ```python
> (df_v1.write.format("delta")
>     .mode("overwrite")
>     .option("replaceWhere", "version = 1")
>     .option("mergeSchema", "true")
>     .save("data/lake/features"))
> ```

### 10.2 Comprobar reproducibilidad exacta con `exceptAll`

Tras recuperar `features_v1` y reentrenar el mismo pipeline con la **misma `seed`**, comprueba que las predicciones son 100 % idénticas usando `exceptAll` en ambas direcciones:

```python
pred_original = model_original.transform(df_bbva_oc).select("Date", "prediction")
pred_reentrenado = model_v1.transform(features_v1).select("Date", "prediction")

dif_a = pred_original.exceptAll(pred_reentrenado).count()
dif_b = pred_reentrenado.exceptAll(pred_original).count()

son_identicos = (dif_a == 0 and dif_b == 0)
print(f"¿Predicciones idénticas?: {son_identicos} (dif_a={dif_a}, dif_b={dif_b})")
```

> **Cuidado:** no compares `exceptAll` sobre la columna `features` si viene en distinto orden o con decimales de otro formato; compara siempre sobre la clave y la etiqueta (`Date`, `prediction`), y haz `exceptAll` en los dos sentidos (`A - B` y `B - A`) para asegurarte de que no sobran ni faltan filas en ninguno.

---

## 11. Perfilado de clusters y exportación a Parquet para Power BI

Un clustering sin interpretación no sirve para negocio. Además, el Bloque 3 conecta directamente con Power BI Desktop (Bloque 2).

### 11.1 Perfilado e interpretación de clusters

Agrupa el DataFrame de predicciones por `prediction` y calcula medias y conteos sobre las variables originales (sin escalar):

```python
from pyspark.sql import functions as F

perfil = (
    predicciones
    .groupBy("prediction")
    .agg(
        F.count("*").alias("Dias"),
        F.round(F.avg("Retorno_Diario_Pct"), 2).alias("Media_Retorno_Pct"),
        F.round(F.avg("Variacion_Intradia_Pct"), 2).alias("Media_Intradia_Pct"),
        F.round(F.avg("Rango_Dia_Pct"), 2).alias("Media_Rango_Pct"),
        F.round(F.avg("Log_Volume"), 2).alias("Media_Log_Vol"),
    )
    .orderBy("prediction")
)
perfil.show(truncate=False)
```

A partir del perfil puedes asignar etiquetas legibles de negocio (p. ej. con `F.when(...)` o en Power BI):

```python
# Ejemplo basado en los 4 clusters reales verificados en BBVA.MC:
pred_etiquetado = predicciones.withColumn(
    "Regimen_Mercado",
    F.when(F.col("prediction") == 0, "Tranquilo / Alcista suave")
     .when(F.col("prediction") == 1, "Volumen institucional alto")
     .when(F.col("prediction") == 2, "Bajista")
     .when(F.col("prediction") == 3, "Alcista fuerte y volátil")
     .otherwise("Otro"),
)
```

> **Cuidado:** los IDs numéricos de cluster (`0, 1, 2, 3`) son **etiquetas arbitrarias** que dependen de la inicialización (`seed`). Antes de escribir un `F.when(F.col("prediction") == ...)`, inspecciona siempre el perfil real de cada número para no etiquetar al revés un cluster alcista como bajista.

### 11.2 Exportar a Parquet limpio para Power BI

Power BI **no soporta el tipo `VectorUDT` de Spark MLlib** (`features_raw`, `features`, `probability`). Si intentas cargar un Parquet con columnas vectoriales en Power BI, fallará al expandir el archivo.

**Reglas antes de exportar:**
1. Expande `probability` (si es GMM) a columnas `double` con `vector_to_array`.
2. Haz un `.select(...)` explícito conservando solo tipos primitivos (`date`, `string`, `int`, `double`) y las claves (`Date`, `Ticker`) para relacionar la tabla con `dim_fecha` y `dim_empresa` en el modelo estrella de Power BI.
3. Usa `.coalesce(1)` para generar un único archivo `.parquet` limpio en la carpeta de exportación.

```python
df_export = (
    pred_probs
    .select(
        "Date",
        "Ticker",
        F.round("Variacion_Intradia_Pct", 4).alias("Variacion_Intradia_Pct"),
        F.round("Rango_Dia_Pct", 4).alias("Rango_Dia_Pct"),
        F.round("Log_Volume", 4).alias("Log_Volume"),
        F.col("prediction").alias("Cluster_GMM"),
        F.round("Prob_Max", 4).alias("Prob_Max"),
        F.round("Prob_C0", 4).alias("Prob_C0"),
        F.round("Prob_C1", 4).alias("Prob_C1"),
        F.round("Prob_C2", 4).alias("Prob_C2"),
    )
)

# Un solo fichero Parquet en data/export/ml/clusters_bbva
df_export.coalesce(1).write.mode("overwrite").parquet("data/export/ml/clusters_bbva")
```

---

## 12. Receta del examen: clustering + Hyperopt + MLflow en 35 minutos

Plan cronometrado para no atascarse el día del examen práctico:

| Minutos | Fase | Qué hacer exactamente | Comprobación rápida |
| --- | --- | --- | --- |
| **0–5** | **Esqueleto MVC + Rutas** | Añade rutas relativas en `src/config/paths.py` (`FEATURE_STORE_PATH`, `MLRUNS_DIR`, `EXPORT_PATH_ML`). Crea `ml_clustering.py`, `feature_store.py`, `mlflow_tracking.py`, `ml_view.py` y `ml_controller.py`. Fija `SEED = 42` y `MLFLOW_ALLOW_FILE_STORE = "true"`. | `python main.py` arranca y cierra Spark sin errores. |
| **5–12** | **Features + Pipeline base** | Lee `data/lake/gold/hecho_cotizacion`, filtra `Ticker`, calcula derivadas si piden, `dropna()`, monta `VectorAssembler → StandardScaler(withMean=True, withStd=True) → KMeans` (o `GaussianMixture`). Evalúa Silhouette (`ClusteringEvaluator`). | Imprime `sizes`, `silhouette` y verifica que `sizes` suma el total de filas. |
| **12–20** | **Hyperopt + MLflow (nested)** | Define `space` (`hp.quniform("k", 2, 8, 1)` o `hp.choice` si comparas algoritmos). Dentro de `with mlflow.start_run()` padre, define `objective(params)` con `int(params["k"])`, `nested=True`, `log_params`, `log_metrics` y `return {"loss": -sil, "status": STATUS_OK}`. Ejecuta `fmin(..., rstate=np.random.default_rng(42), max_evals=6)`. | Se crea `mlruns/`, imprime `best` (y `space_eval` si usas `hp.choice`). |
| **20–28** | **Consulta runs + Feature Store / GMM** | Implementa `obtener_runs_ordenadas` (`mlflow.search_runs` + `dropna` + `sort_values`) y `listar_experimentos` (`mlflow.search_experiments`). Si entra Feature Store, guarda v1 en Delta y verifica `exceptAll().count() == 0`. Si entra GMM, añade `calcular_aic_bic_gmm` + `vector_to_array("probability")`. | Las runs salen ordenadas por métrica y `AIC/BIC` o `exceptAll` cuadran. |
| **28–35** | **Perfilado + Export + Limpieza** | Perfilado con `groupBy("prediction").agg(...)`. Si piden exportar para Power BI, haz `.select(...)` sin `VectorUDT` y `.coalesce(1).write.mode("overwrite").parquet(...)`. Revisa que cada ejercicio tenga `# EjN` + `print("EjN")`, sin `print` sobrantes ni rutas absolutas. | Ejecución limpia completa de `main.py` de principio a fin. |

---

## 13. Errores frecuentes y cómo evitarlos

| # | Error típico | Síntoma / Excepción | Solución segura |
| --- | --- | --- | --- |
| 1 | **Exportar columnas `VectorUDT` a Parquet para Power BI** | Power BI falla al leer `features` o `probability` (tipo `struct` binario no tabular). | Expandir `probability` con `vector_to_array` y hacer `.select(...)` solo con columnas primitivas antes de `.parquet(...)`. |
| 2 | **Pasar `k` como `float` salido de `hp.quniform`** | `TypeError: Invalid param value given for param "k". Could not convert 3.0` (o fallo en JVM). | Convertir siempre: `k_val = int(params["k"])`. |
| 3 | **Evaluar Silhouette con 1 solo cluster efectivo** | `IllegalArgumentException: Number of clusters must be greater than one` (común en GMM mal inicializado o datos extremos). | Comprobar antes: `if predictions.select("prediction").distinct().count() < 2: return -1.0`. |
| 4 | **GMM con covarianza singular o features constantes/colineales** | `SingularMatrixException` o `logLikelihood = -inf` / `NaN`. | Eliminar columnas constantes (`Dividends`, `Stock_Splits`), escalar con `StandardScaler(withMean=True, withStd=True)`, evitar columnas 100 % redundantes (p. ej. `Close` y `Adj_Close` juntas sin ruido), envolver `fit` en `try/except` dentro de Hyperopt. |
| 5 | **Rutas de `mlruns` en Windows y bloqueo de FileStore en MLflow 3.18** | `file:///C:\Users\...` inválido en Windows o `MlflowException: filesystem tracking backend is in maintenance mode`. | Usar `os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"` y `Path("mlruns").resolve().as_uri()` (o `sqlite:///mlflow.db`). |
| 6 | **Llamar a `mlflow.list_experiments()`** | `AttributeError: module 'mlflow' has no attribute 'list_experiments'` (eliminado en MLflow 2+/3.x). | Usar **`mlflow.search_experiments()`**. |
| 7 | **Olvidar `withMean=True` en `StandardScaler`** | Las variables se escalan en desviación típica pero NO se centran en 0 (afecta a distancia coseno y al desescalado). | Escribir siempre `StandardScaler(inputCol=..., outputCol=..., withMean=True, withStd=True)`. |
| 8 | **Acceder a `.summary` tras `mlflow.spark.load_model()`** | `RuntimeError: No training summary available for this KMeansModel`. | Comprobar `stage.hasSummary` o registrar `trainingCost` / `logLikelihood` justo tras `.fit()`, nunca tras recargar. |
| 9 | **Leer `best` directamente cuando `space` usa `hp.choice`** | `best` devuelve índices (`0`, `1`) en vez de `"kmeans"` o `"gmm"`. | Decodificar siempre con `space_eval(space, best)`. |
| 10 | **Usar `distanceMeasure="euclidean"` en `ClusteringEvaluator`** | `IllegalArgumentException: distanceMeasure given invalid value euclidean`. | En `ClusteringEvaluator` el valor válido es **`"squaredEuclidean"`** (o `"cosine"`). |
| 11 | **Dejar nulos en features (`Sentimiento` o `lag`)** | `SparkException: Values to assemble cannot be null` en `VectorAssembler`. | Aplicar `.dropna(subset=feature_cols)` antes de entrenar y `handleInvalid="skip"` en `VectorAssembler`. |
| 12 | **No filtrar la run padre al consultar `mlflow.search_runs()`** | Aparece una fila con `metrics.silhouette = NaN` al principio o al final de la tabla ordenada. | Aplicar `.dropna(subset=["metrics.silhouette"])` antes de `.sort_values(...)`. |
