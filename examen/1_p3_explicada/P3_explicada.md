# La P3 explicada (para quien no la hizo)

Enunciado original: [P3_Enunciado.pdf](../0_material_oficial/P3_Enunciado.pdf). Código de la entrega (hecho por Álvaro, en MVC): `src/` en la raíz del repo.

Esta guía tiene tres partes:

1. **Las ideas** que tienes que entender (sin código).
2. **El código mínimo** de cada pieza, en script plano. En el examen **no hace falta MVC**, así que esto es lo que escribirías.
3. **Dónde está cada cosa en el código de Álvaro**, por si quieres ver la versión completa.

---

## 1. Las ideas en 5 minutos

**Qué es la P3.** Agrupar datos (clustering) con Spark de forma que cada entrenamiento quede **registrado, sea reproducible y se pueda comparar**. A eso lo llaman MLOps. Las piezas son:

```
datos ──► VectorAssembler ──► StandardScaler ──► KMeans / GaussianMixture ──► prediction
          (columnas → vector)   (misma escala)    (agrupa)
          └────────────────────── Pipeline ──────────────────────┘
                                     │
                     Hyperopt prueba varios k ──► cada intento es una run de MLflow
```

| Pieza | Qué hace | Frase para el examen |
|---|---|---|
| **VectorAssembler** | Junta varias columnas numéricas en una sola columna `features` (un vector). | Los algoritmos de Spark ML solo aceptan una columna de tipo vector. |
| **StandardScaler** | Deja cada variable con media 0 y desviación 1. | Si una variable está en miles y otra en unidades, la grande domina la distancia. |
| **KMeans** | Reparte los puntos en `k` grupos según la distancia al centro de cada grupo. | Cada punto pertenece a un solo cluster. |
| **GaussianMixture (GMM)** | Supone que los datos salen de `k` campanas de Gauss y calcula la probabilidad de cada punto de pertenecer a cada una. | Asignación "blanda": además de `prediction` da `probability`. Clusters elípticos, no solo esféricos. |
| **Pipeline** | Encadena las etapas. `pipeline.fit(df)` devuelve un `PipelineModel` que hace todo de una vez. | Transformer = transforma (`transform`). Estimator = aprende (`fit`) y devuelve un Transformer. |
| **ClusteringEvaluator** | Calcula la **silhouette**: de -1 a 1, cuanto más alta, mejor separados los grupos. | Cerca de 1 = clusters claros; cerca de 0 = solapados. |
| **Hyperopt** | Prueba automáticamente valores de `k` y se queda con el que da menor `loss`. | **Minimiza**, así que si la métrica es "mayor es mejor" (silhouette) se devuelve `-silhouette`. |
| **MLflow** | Guarda cada intento (run) con sus parámetros, métricas y modelo dentro de un experimento. | Experimento = proyecto; run = un entrenamiento concreto con su `run_id`. |
| **Feature store** | Guardar las features con una columna `version` en Delta para poder reentrenar con exactamente los mismos datos. | Congela los datos de entrada; junto con la seed, el resultado es idéntico. |
| **Correlación de Pearson** | Mide la relación lineal entre dos variables (-1 a 1). | Variables muy correlacionadas (≈1) son redundantes: sobra una para el clustering. |

**Las dos semillas (pregunta casi segura).**

- `KMeans(seed=42)` → fija la **inicialización de los centroides**. Mismo k + mismos datos = mismos clusters.
- `fmin(..., rstate=np.random.default_rng(42))` → fija **qué valores de k propone Hyperopt** y en qué orden.
- (Extra) `random.seed(42)` y `np.random.seed(42)` → el azar de Python/NumPy. Spark **no** usa estos; por eso cada algoritmo de Spark lleva su propio `seed`.

**Métricas para "usa otra métrica distinta a la anterior"** (lo pide la P3 y puede caer):

| Métrica | Cómo | Mejor si… | Para Hyperopt devuelves… |
|---|---|---|---|
| Silhouette euclídea | `ClusteringEvaluator()` (por defecto) | más alta | `-sil` |
| Silhouette coseno | `ClusteringEvaluator(distanceMeasure="cosine")` | más alta | `-sil` |
| Coste de KMeans (WSSSE / inercia) | `modelo.stages[-1].summary.trainingCost` | más bajo, **pero siempre baja al subir k** → no sirve sola para elegir k | `coste` |
| Davies-Bouldin (lo usó Álvaro) | `sklearn.metrics.davies_bouldin_score` (hay que hacer `collect`) | más bajo | `db` |
| Log-likelihood de GMM | `modelo.stages[-1].summary.logLikelihood` | más alto | `-ll` |

> La más rápida de escribir en el examen es la **silhouette coseno**: es la misma línea cambiando un parámetro.

---

## 2. El código mínimo (script plano, sin MVC)

Esto es **toda la P3 en un solo fichero**. Apréndete este esqueleto: los ejercicios 13 a 16 de la profesora salen de aquí.

```python
import os, random
import numpy as np
import mlflow, mlflow.spark
from hyperopt import hp, fmin, tpe, Trials, STATUS_OK
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans, GaussianMixture
from pyspark.ml.evaluation import ClusteringEvaluator

SEED = 42
random.seed(SEED)        # azar de Python
np.random.seed(SEED)     # azar de NumPy (Spark no lo usa: cada algoritmo lleva su seed)

spark = SparkSession.builder.appName("P3").master("local[*]").getOrCreate()

# --- Datos: BBVA, Open y Close (Ej1 de la P3) ---
df = (spark.read.parquet("data/export/gold/hecho_cotizacion")
      .filter(F.col("Ticker") == "BBVA.MC")
      .select("Date", "Open", "Close").dropna())

COLS = ["Open", "Close"]

def crear_pipeline(k):
    assembler = VectorAssembler(inputCols=COLS, outputCol="features")
    scaler = StandardScaler(inputCol="features", outputCol="scaled", withMean=True, withStd=True)
    kmeans = KMeans(featuresCol="scaled", k=k, seed=SEED)   # seed del modelo: fija los centroides iniciales
    return Pipeline(stages=[assembler, scaler, kmeans])

evaluador = ClusteringEvaluator(featuresCol="scaled", metricName="silhouette")

# --- Ej1: Pipeline + MLflow, sin Hyperopt ---
mlflow.set_tracking_uri("file:///" + os.path.abspath("mlruns"))
mlflow.set_experiment("kmeans_BBVA_ej1")
for k in range(2, 7):
    with mlflow.start_run():
        modelo = crear_pipeline(k).fit(df)
        sil = evaluador.evaluate(modelo.transform(df))
        mlflow.log_param("k", k)
        mlflow.log_metric("silhouette", sil)
        mlflow.spark.log_model(modelo, "modelo")
        print(k, sil)

# --- Ej2: Hyperopt + MLflow con otra métrica (silhouette coseno) ---
evaluador_cos = ClusteringEvaluator(featuresCol="scaled", distanceMeasure="cosine")
mlflow.set_experiment("kmeans_BBVA")

def objetivo(params):
    k = int(params["k"])                      # quniform devuelve float
    with mlflow.start_run():
        modelo = crear_pipeline(k).fit(df)
        sil = evaluador_cos.evaluate(modelo.transform(df))
        mlflow.log_param("k", k)
        mlflow.log_metric("silhouette_cos", sil)
    return {"loss": -sil, "status": STATUS_OK}  # Hyperopt minimiza → negativo

espacio = {"k": hp.quniform("k", 2, 8, 1)}     # 2..8 → al menos 5 valores
mejor = fmin(fn=objetivo, space=espacio, algo=tpe.suggest, max_evals=10,
             trials=Trials(), rstate=np.random.default_rng(SEED))  # seed de Hyperopt: fija qué k prueba
print("Mejor k:", int(mejor["k"]))

# --- Ej3: recuperar las runs ordenadas por la métrica ---
exp = mlflow.get_experiment_by_name("kmeans_BBVA")
runs = mlflow.search_runs(experiment_ids=[exp.experiment_id])
runs = runs.sort_values("metrics.silhouette_cos", ascending=False)
for _, r in runs.iterrows():
    print(r["run_id"], "k =", r["params.k"], "silhouette_cos =", r["metrics.silhouette_cos"])

# --- Ej4: feature store con columna version ---
df.withColumn("version", F.lit(1)).write.format("delta").mode("overwrite").save("data/lake/features")
v1 = spark.read.format("delta").load("data/lake/features").filter(F.col("version") == 1)
k = int(mejor["k"])
a = crear_pipeline(k).fit(df).transform(df).orderBy("Date").select("prediction").collect()
b = crear_pipeline(k).fit(v1).transform(v1).orderBy("Date").select("prediction").collect()
print("Mismo resultado:", a == b)   # True gracias a la seed fija + features congeladas

# --- Clase 2: GaussianMixture (mismo pipeline cambiando la última etapa) ---
gmm = GaussianMixture(featuresCol="scaled", k=3, seed=SEED)
modelo_gmm = Pipeline(stages=[VectorAssembler(inputCols=COLS, outputCol="features"),
                              StandardScaler(inputCol="features", outputCol="scaled", withMean=True, withStd=True),
                              gmm]).fit(df)
print(modelo_gmm.stages[-1].weights)            # peso de cada gaussiana
modelo_gmm.stages[-1].gaussiansDF.show(truncate=False)   # media y covarianza

# --- Clase 2: correlación ---
from pyspark.ml.stat import Correlation
print(df.stat.corr("Open", "Close"))                              # dos columnas
vec = VectorAssembler(inputCols=COLS, outputCol="v").transform(df)
print(Correlation.corr(vec, "v").head()[0].toArray())              # matriz
```

---

## 3. Qué pide cada ejercicio de la P3 y qué hizo Álvaro

| Ej | Qué pide | Qué sale en la entrega | Código |
|---|---|---|---|
| **Ej1** | Pipeline VectorAssembler + KMeans con MLflow, BBVA (Open, Close), sin Hyperopt. Mostrar el número de clusters correcto. | Prueba k = 2..6 a mano, registra cada uno en MLflow y elige el de **mayor silhouette**. Añade un StandardScaler. | `ml_controller.py` → `ejecutar_ej1` |
| **Ej2** | Hyperopt para el mejor k (≥ 5 valores) con **otra métrica**, cada intento en MLflow, las dos seeds explicadas. | Hyperopt con `hp.quniform("k", 1.5, 6.5, 1)`, 10 intentos, métrica **Davies-Bouldin** (menor es mejor, así que `loss = db` sin signo). | `hyperparam_search.py` → `buscar_k` |
| **Ej3** | Función que recupere todas las runs, ordenadas por la métrica, mostrando run_id, parámetros y métrica. | `mlflow.search_runs` + `sort_values("metrics.davies_bouldin")`. | `experiment_tracker.py` → `runs_ordenadas` |
| **Ej4** (opc.) | Feature store con columna `version`: guardar v1, recuperarla, reentrenar y comprobar que sale igual. | Guarda en Delta con `replaceWhere "version = 1"` (sobrescribe solo esa versión). Compara las etiquetas día a día. | `feature_store.py` |
| **Ej5** (opc.) | Repetir con otra empresa en otro experimento; listar experimentos y su mejor run. | Hace lo mismo con **SAN.MC** en `kmeans_SAN`. `mlflow.search_experiments()`. | `ejecutar_ej5` |
| **Ej6** | Crear `Return`, `RangeLow`, `RangeOpen` y la matriz de Pearson de 9 variables. | `Correlation.corr`. Open/High/Low/Close ≈ 1 entre sí → redundantes; se queda con una de precio, Return y un rango. | `market_features.py` |
| **Ej7** | Correlación Sentimiento–Return diaria, fila a fila. | `df.stat.corr("Sentimiento", "Return")` → casi 0. | `correlacion_diaria` |
| **Ej8** | Agrupar por sector y mes, `RetMedioMes` y `SentMedioMes`, y su correlación. | `date_format(Date, "yyyy-MM")` + `groupBy("Sector", "Mes")`. Además mira si el sentimiento predice el mes siguiente con `F.lead`. | `resumen_mensual_sector` |
| **Ej9** (opc.) | Features no redundantes escaladas, KMeans y GMM, ≥ 3 valores de k, otra métrica distinta a silhouette, todo en MLflow. | Features `Return`, `RangeOpen`, `LogVolumeRel`; objetivo "días tranquilos vs volátiles"; compara KMeans y GMM con el **Adjusted Rand Index**. | `ejecutar_ej9` |

Las conclusiones redactadas están en `memoria/memoria_p3.tex` (raíz del repo).

### Cosas del código de Álvaro que puedes simplificar en el examen

- **No necesitas clases** (`ClusteringPipelineModel`, `ExperimentTrackerModel`…). Un par de funciones (`crear_pipeline(k)`, `objetivo(params)`) bastan.
- **Davies-Bouldin necesita sklearn y un `collect()`**. En el examen es más rápido usar la silhouette con `distanceMeasure="cosine"` o el `trainingCost`.
- **`hp.quniform("k", K_MIN - 0.5, K_MAX + 0.5, 1)`**: el ±0,5 es para que los extremos salgan con la misma probabilidad que el resto. Con `hp.quniform("k", 2, 6, 1)` también vale.
- **`space_eval`**: traduce lo que devuelve `fmin`. Con `quniform` basta `int(mejor["k"])`; con `hp.choice`, `fmin` devuelve el **índice** de la lista, no el valor, y ahí sí hace falta `space_eval(espacio, mejor)`.

---

## 4. Autoevaluación (respóndelo en voz alta sin mirar)

1. ¿Por qué hace falta VectorAssembler antes de KMeans?
2. ¿Qué es un Transformer y qué es un Estimator? Pon un ejemplo de cada uno del pipeline.
3. ¿Qué devuelve `pipeline.fit(df)`? ¿Y `modelo.transform(df)`?
4. ¿Por qué se escalan las variables? ¿Qué pasaría con `Close` (≈10 €) y `Volume` (≈10 millones) sin escalar?
5. ¿Qué fija `KMeans(seed=…)`? ¿Y `rstate` en `fmin`?
6. ¿Por qué la función objetivo devuelve `-silhouette`?
7. ¿Qué diferencia hay entre un experimento y una run en MLflow? ¿Cómo sacas el id de un experimento a partir de su nombre?
8. ¿Qué columnas tiene el DataFrame que devuelve `mlflow.search_runs`?
9. ¿En qué se diferencia GaussianMixture de KMeans? ¿Qué son `weights` y `gaussiansDF`?
10. Si Open y Close tienen correlación 0,99, ¿las meterías las dos en un clustering? ¿Por qué?
11. ¿Para qué sirve guardar las features con una columna `version` si Delta ya tiene time travel?

<details><summary>Respuestas</summary>

1. Los algoritmos de Spark ML reciben una sola columna de tipo vector, no varias columnas sueltas.
2. Transformer: `transform(df)` → otro df (VectorAssembler). Estimator: `fit(df)` → un modelo, que es un Transformer (StandardScaler, KMeans).
3. `fit` → `PipelineModel` (todas las etapas ya entrenadas). `transform` → el df con las columnas nuevas `features`, `scaled` y `prediction`.
4. KMeans usa distancias. Sin escalar, el volumen decidiría él solo los grupos y el precio no contaría.
5. La seed del modelo fija los centroides iniciales. `rstate` fija la secuencia de valores de k que propone Hyperopt.
6. Porque `fmin` minimiza la `loss` y la silhouette es "mayor es mejor".
7. Experimento = carpeta/proyecto que agrupa intentos de un mismo problema. Run = un intento con sus parámetros y métricas. `mlflow.get_experiment_by_name("x").experiment_id`.
8. `run_id`, `status`, `start_time`, `end_time`, `params.<nombre>`, `metrics.<nombre>`, `tags.*`…
9. KMeans asigna cada punto a un solo grupo por distancia (clusters esféricos). GMM da probabilidades de pertenencia y admite clusters elípticos. `weights` = proporción de cada gaussiana (suman 1). `gaussiansDF` = media y covarianza de cada una.
10. No: aportan la misma información y le darían el doble de peso al precio. Me quedo con una.
11. La columna `version` hace explícito con qué datos se entrenó y permite leer una versión con un simple `filter`, aunque la tabla se haya reescrito muchas veces.

</details>
