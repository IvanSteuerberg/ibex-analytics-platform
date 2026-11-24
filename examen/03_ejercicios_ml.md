# Bloque 3 — Ejercicios prácticos de ML no supervisado (K-Means, GMM, Hyperopt y MLflow)

> **Cómo usar esta batería de ejercicios:** los 14 ejercicios siguen el formato exacto de las prácticas y del examen de MDAT (arquitectura MVC, rutas relativas, etiqueta `# EjN` + `print("EjN")`, lógica reutilizable en `src/models/`, orquestación en `src/controllers/`, impresión en `src/views/`). Todos trabajan sobre la tabla Delta real `data/lake/gold/hecho_cotizacion` (36 empresas del IBEX-35, 535 sesiones por empresa, del `2024-10-01` al `2026-11-04`).
>
> **Niveles de dificultad:**
> - ★ Fundamentos (Pipeline, K-Means, codo, escalado)
> - ★★ Nivel examen estándar (Hyperopt, seeds, MLflow, Feature Store, GMM básico, comparativas)
> - ★★★ Nivel examen alto (AIC/BIC en GMM, mini-AutoML con `hp.choice`, perfilado de negocio y exportación Power BI)

---

## Base MVC compartida para todos los ejercicios

Para no repetir el esqueleto en cada ejercicio, todas las soluciones reutilizan la misma base MVC descrita en [03_ml_kmeans_gmm.md](./03_ml_kmeans_gmm.md):

- `src/config/spark_session.py`: `get_spark_session()` (módulo aparte con soporte Delta).
- `src/config/paths.py`:
  - `GOLD_PATH_HECHO = "data/lake/gold/hecho_cotizacion"` (resuelto desde `PROJECT_ROOT`)
  - `FEATURE_STORE_PATH = "data/lake/features"`
  - `MLRUNS_DIR = PROJECT_ROOT / "mlruns"`
  - `EXPORT_PATH_ML = "data/export/ml/clusters_bbva"`
- `src/models/ml_clustering.py`: clase `ClusteringModel` con `preparar_datos_empresa`, `construir_pipeline_kmeans`, `construir_pipeline_gmm`, `evaluar_silhouette`, `desescalar_centroides`, `calcular_aic_bic_gmm`, `expandir_probabilidades` y `perfilar_clusters`.
- `src/models/feature_store.py`: clase `FeatureStoreModel` con `guardar_version` y `leer_version`.
- `src/models/mlflow_tracking.py`: clase `MLflowTrackingModel` (fija `os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"` y `Path("mlruns").resolve().as_uri()`, con `seleccionar_experimento`, `listar_experimentos`, `obtener_runs_ordenadas` y `cargar_modelo`).
- `src/views/ml_view.py`: clase `MLView` (solo imprime).
- `src/controllers/ml_controller.py`: clase `MLController` con un método `ejecutar_ejN()` por ejercicio.

En `main.py`, cada ejercicio se invoca respetando estrictamente la normativa del profesor:

```python
# Ej1
print("Ej1")
controller.ejecutar_ej1()
```

---

## Bloque A — Fundamentos de Pipeline y K-Means (★)

### Ej1 (★) — Pipeline K-Means sobre BBVA (`Open`, `Close`) con MLflow

**Enunciado:**
Crea una `Pipeline` en Spark MLlib que encadene `VectorAssembler`, `StandardScaler` (`withMean=True, withStd=True`) y `KMeans` ($k=3$, `seed=42`) sobre los datos de `BBVA.MC` usando únicamente `Open` y `Close` de la capa `gold` (`data/lake/gold/hecho_cotizacion`). Registra el entrenamiento en MLflow (experimento `kmeans_BBVA_ej1`, **sin Hyperopt**) guardando parámetros, métricas (`silhouette` y `training_cost`) y el modelo Spark. Muestra por consola el número de filas, los tamaños de cada cluster, la Silhouette (`squaredEuclidean`), el `trainingCost` y los centroides desescalados en euros.

<details>
<summary>Pista</summary>

1. Filtra `Ticker == "BBVA.MC"`, selecciona `Date`, `Ticker`, `Open`, `Close` y aplica `.dropna()`.
2. Accede al estimador entrenado con `model.stages[-1]` (`summary.clusterSizes`, `summary.trainingCost`) y al escalador con `model.stages[1]` (`mean`, `std`).
3. Para desescalar cada centroide `c`: `c * std + mean`.
4. Usa `mlflow.spark.log_model(model, artifact_path="model")` dentro de `with mlflow.start_run():`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
import mlflow
import mlflow.spark

def ejecutar_ej1(self):
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", ["Open", "Close"])
    self.tracker.seleccionar_experimento("kmeans_BBVA_ej1")

    with mlflow.start_run(run_name="kmeans_k3_bbva"):
        pipe = self.clustering.construir_pipeline_kmeans(
            ["Open", "Close"], k=3, seed=self.seed, escalar=True
        )
        model = pipe.fit(df_bbva)
        pred = model.transform(df_bbva)

        sil = self.clustering.evaluar_silhouette(pred, distance_measure="squaredEuclidean")
        km_stage = model.stages[-1]
        cost = float(km_stage.summary.trainingCost)
        sizes = km_stage.summary.clusterSizes
        centroides = self.clustering.desescalar_centroides(model)

        mlflow.log_params({"algoritmo": "kmeans", "ticker": "BBVA.MC", "k": 3, "seed": self.seed})
        mlflow.log_metrics({"silhouette": sil, "training_cost": cost})
        mlflow.spark.log_model(model, artifact_path="model")

    self.view.mostrar_resumen_ej1(df_bbva.count(), 3, sizes, sil, cost, centroides)
```

**Vista (`src/views/ml_view.py`):**

```python
@staticmethod
def mostrar_resumen_ej1(filas: int, k: int, sizes: list, sil: float, cost: float, centroides: list):
    print(f"Filas BBVA: {filas} | k={k} | tamaños={sizes} | silhouette={sil:.4f} | trainingCost={cost:.4f}")
    cent_fmt = [[round(float(x), 3) for x in c] for c in centroides]
    print(f"Centroides desescalados [Open, Close] (€): {cent_fmt}")
```

**Invocación en `main.py`:**

```python
# Ej1
print("Ej1")
controller.ejecutar_ej1()
```

**Salida esperada aproximada (verificada sobre la gold real):**

```text
Ej1
Filas BBVA: 535 | k=3 | tamaños=[119, 214, 202] | silhouette=0.7942 | trainingCost=115.1360
Centroides desescalados [Open, Close] (€): [[23.178, 23.209], [11.44, 11.466], [18.16, 18.186]]
```

> **Interpretación:** los 3 clusters capturan limpiamente tres fases de cotización de BBVA en el periodo 2024–2026: zona baja (~11.45 €, 214 días), zona intermedia (~18.17 €, 202 días) y zona alta (~23.19 €, 119 días).

</details>

---

### Ej2 (★) — Método del codo (`trainingCost`) y Silhouette para $k \in [2..8]$

**Enunciado:**
Sobre el mismo dataset de `BBVA.MC` (`Open`, `Close` escalados), entrena K-Means con `seed=42` para todos los valores de $k$ de 2 a 8. Guarda en una función reutilizable del modelo el cálculo de `trainingCost`, `silhouette` y `clusterSizes` para una lista de `k`, imprime la tabla comparativa por consola y añade una breve reflexión impresa explicando qué $k$ elegirías según el método del codo y por qué puede aparecer algún repunte puntual del coste.

<details>
<summary>Pista</summary>

Itera `for k in range(2, 9):` reutilizando `construir_pipeline_kmeans`. Guarda una lista de diccionarios en el modelo y pásala a la vista para imprimir la tabla formateada. Fíjate en la caída entre $k=2 \to 3 \to 4$ y en el valor de $k=6$.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Modelo (`src/models/ml_clustering.py` — añadir método):**

```python
def evaluar_rango_codo(self, df: DataFrame, feature_cols: list[str], k_min: int, k_max: int, seed: int = 42) -> list[dict]:
    resultados = []
    for k in range(k_min, k_max + 1):
        model = self.construir_pipeline_kmeans(feature_cols, k=k, seed=seed, escalar=True).fit(df)
        pred = model.transform(df)
        km_stage = model.stages[-1]
        resultados.append({
            "k": k,
            "cost": float(km_stage.summary.trainingCost),
            "silhouette": self.evaluar_silhouette(pred, "squaredEuclidean"),
            "sizes": km_stage.summary.clusterSizes,
        })
    return resultados
```

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej2(self):
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", ["Open", "Close"])
    resultados = self.clustering.evaluar_rango_codo(df_bbva, ["Open", "Close"], k_min=2, k_max=8, seed=self.seed)
    self.view.mostrar_tabla_codo(resultados)
    self.view.mostrar_texto(
        "Reflexión: el codo principal está en k=3 (coste baja un 56% desde k=2 manteniendo silhouette=0.7942). "
        "En k=6 el coste repunta (58.37 > 34.62 de k=5) porque K-Means depende de la inicialización y puede "
        "caer en un mínimo local subóptimo."
    )
```

**Vista (`src/views/ml_view.py`):**

```python
@staticmethod
def mostrar_tabla_codo(resultados: list[dict]):
    for r in resultados:
        print(f"k={r['k']} | cost={r['cost']:7.2f} | silhouette={r['silhouette']:.4f} | sizes={r['sizes']}")
```

**Salida esperada aproximada:**

```text
Ej2
k=2 | cost= 261.52 | silhouette=0.8029 | sizes=[268, 267]
k=3 | cost= 115.14 | silhouette=0.7942 | sizes=[119, 214, 202]
k=4 | cost=  68.24 | silhouette=0.7688 | sizes=[119, 92, 194, 130]
k=5 | cost=  34.62 | silhouette=0.7967 | sizes=[145, 91, 87, 123, 89]
k=6 | cost=  58.37 | silhouette=0.7162 | sizes=[73, 211, 62, 64, 75, 50]
k=7 | cost=  14.36 | silhouette=0.8145 | sizes=[121, 50, 73, 91, 63, 75, 62]
k=8 | cost=  11.91 | silhouette=0.8162 | sizes=[121, 47, 62, 91, 63, 74, 40, 37]
Reflexión: el codo principal está en k=3 (coste baja un 56% desde k=2 manteniendo silhouette=0.7942). En k=6 el coste repunta (58.37 > 34.62 de k=5) porque K-Means depende de la inicialización y puede caer en un mínimo local subóptimo.
```

</details>

---

### Ej3 (★) — Impacto del escalado (`StandardScaler`) mezclando `Open` y `Volume`

**Enunciado:**
Entrena K-Means ($k=3$, `seed=42`) sobre `BBVA.MC` usando `["Open", "Volume"]` en dos versiones: **sin escalar** y **con `StandardScaler(withMean=True, withStd=True)`**. Muestra para ambos casos la Silhouette, los tamaños de cluster y el perfil medio (`Media_Open`, `Media_Volume`). Imprime una reflexión explicando por qué la Silhouette más alta del modelo sin escalar es engañosa.

<details>
<summary>Pista</summary>

Reutiliza `construir_pipeline_kmeans(..., escalar=False)` y `escalar=True`, y luego llama a `perfilar_clusters(pred, ["Open", "Volume"])`. Compara cuánto varía `Media_Open` entre clusters en cada versión.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej3(self):
    cols = ["Open", "Volume"]
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols)

    for escalar in (False, True):
        model = self.clustering.construir_pipeline_kmeans(cols, k=3, seed=self.seed, escalar=escalar).fit(df_bbva)
        pred = model.transform(df_bbva)
        sil = self.clustering.evaluar_silhouette(pred)
        sizes = model.stages[-1].summary.clusterSizes
        perfil = self.clustering.perfilar_clusters(pred, cols)
        self.view.mostrar_texto(f"escalar={escalar} | silhouette={sil:.4f} | sizes={sizes}")
        self.view.mostrar_dataframe(perfil)

    self.view.mostrar_texto(
        "Reflexión: sin escalar, Volume (~10^7) es seis órdenes de magnitud mayor que Open (~16 €), por lo que "
        "la distancia euclídea ignora Open y solo corta el volumen en 3 franjas [484, 45, 6]. Aunque la Silhouette "
        "(0.9056) parezca mayor, el clustering es unidimensional. Con StandardScaler ambas variables pesan igual "
        "y se distinguen sesiones de precio bajo (~12.4 €), precio alto (~20.9 €) y picos de volumen (~47.4M)."
    )
```

**Salida esperada aproximada:**

```text
Ej3
escalar=False | silhouette=0.9056 | sizes=[484, 45, 6]
+----------+----+----------+--------------+
|prediction|Dias|Media_Open|  Media_Volume|
+----------+----+----------+--------------+
|         0| 484|    16.788|    8289936.13|
|         1|  45|    14.822|  2.46576872E7|
|         2|   6|    13.707|6.9622659667E7|
+----------+----+----------+--------------+

escalar=True | silhouette=0.6932 | sizes=[258, 260, 17]
+----------+----+----------+--------------+
|prediction|Dias|Media_Open|  Media_Volume|
+----------+----+----------+--------------+
|         0| 258|    12.424|   9021434.171|
|         1| 260|    20.885|   9256958.273|
|         2|  17|    14.073|4.7371870706E7|
+----------+----+----------+--------------+
```

</details>

---

## Bloque B — Hyperopt, Seeds y MLflow (★★)

### Ej4 (★★) — Búsqueda con Hyperopt ($k \in [2..8]$) usando Silhouette `cosine` y las dos semillas

**Enunciado:**
Partiendo del Ej1 (`BBVA.MC`, `["Open", "Close"]` escalados), implementa una búsqueda automática de hiperparámetros con **Hyperopt** (`hp.quniform("k", 2, 8, 1)`, `max_evals=7`) que maximice la **Silhouette con distancia `cosine`** (métrica distinta a `squaredEuclidean`). Registra cada intento en el experimento MLflow `kmeans_BBVA_hyperopt_cosine` como run anidada (`nested=True`) bajo una run padre, guardando también cada `PipelineModel` con `mlflow.spark.log_model`. Fija las dos semillas (`seed=42` en K-Means y `rstate=np.random.default_rng(42)` en `fmin`), muestra el mejor `k` encontrado y explica por consola qué fija cada semilla.

<details>
<summary>Pista</summary>

1. Convierte `k_val = int(params["k"])` porque `hp.quniform` devuelve `float`.
2. Como Hyperopt minimiza, devuelve `{"loss": -sil_cos, "status": STATUS_OK}`.
3. En `ClusteringEvaluator`, pasa `distanceMeasure="cosine"`.
4. Envuelve `fmin(...)` dentro de un `with mlflow.start_run(run_name="hyperopt_bbva_cosine"):` padre y usa `nested=True` dentro de `objective`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
import mlflow
import mlflow.spark
import numpy as np
from hyperopt import STATUS_OK, Trials, fmin, hp, tpe

def ejecutar_ej4(self):
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", ["Open", "Close"])
    self.tracker.seleccionar_experimento("kmeans_BBVA_hyperopt_cosine")
    space = {"k": hp.quniform("k", 2, 8, 1)}

    with mlflow.start_run(run_name="hyperopt_bbva_cosine"):
        def objective(params):
            k_val = int(params["k"])
            with mlflow.start_run(run_name=f"k_{k_val}", nested=True):
                pipe = self.clustering.construir_pipeline_kmeans(
                    ["Open", "Close"], k=k_val, seed=self.seed, escalar=True
                )
                model = pipe.fit(df_bbva)
                pred = model.transform(df_bbva)
                sil_cos = self.clustering.evaluar_silhouette(pred, distance_measure="cosine")
                cost = float(model.stages[-1].summary.trainingCost)

                mlflow.log_params({"algoritmo": "kmeans", "k": k_val, "seed": self.seed, "metrica": "cosine"})
                mlflow.log_metrics({"silhouette_cosine": sil_cos, "training_cost": cost})
                mlflow.spark.log_model(model, artifact_path="model")
                return {"loss": -sil_cos, "status": STATUS_OK}

        trials = Trials()
        best = fmin(
            fn=objective,
            space=space,
            algo=tpe.suggest,
            max_evals=7,
            trials=trials,
            rstate=np.random.default_rng(self.seed),
        )
        best_k = int(best["k"])
        best_sil = float(-min(trials.losses()))
        mlflow.log_param("best_k", best_k)
        mlflow.log_metric("best_silhouette_cosine", best_sil)

    self.view.mostrar_texto(f"Mejor k (Hyperopt, Silhouette cosine): {best_k} | silhouette_cosine={best_sil:.4f}")
    self.view.mostrar_texto(
        "Semillas: (1) seed=42 en KMeans fija la inicialización de los centroides dentro de Spark, "
        "garantizando que un mismo k produzca siempre idénticos clusters; (2) rstate=np.random.default_rng(42) "
        "en fmin fija qué secuencia de valores de k propone Hyperopt (TPE), haciendo reproducible la búsqueda."
    )
```

**Salida esperada aproximada:**

```text
Ej4
Mejor k (Hyperopt, Silhouette cosine): 3 | silhouette_cosine=0.2490
Semillas: (1) seed=42 en KMeans fija la inicialización de los centroides dentro de Spark, garantizando que un mismo k produzca siempre idénticos clusters; (2) rstate=np.random.default_rng(42) en fmin fija qué secuencia de valores de k propone Hyperopt (TPE), haciendo reproducible la búsqueda.
```

> **Nota analítica:** con `Open` y `Close` centrados (`withMean=True`), casi todos los días caen sobre la recta $y \approx x$, así que solo hay dos direcciones angulares opuestas; por eso la Silhouette coseno alcanza su máximo en $k=3$ (`0.2490`) y se vuelve negativa para $k \ge 4$.

</details>

---

### Ej5 (★★) — La trampa de minimizar `trainingCost` directamente con Hyperopt

**Enunciado:**
Ejecuta una búsqueda con Hyperopt ($k \in [2..8]$, `max_evals=7`, `rstate=np.random.default_rng(42)`) sobre `BBVA.MC` (`Open`, `Close`) cuya función objetivo devuelva directamente `{"loss": training_cost, "status": STATUS_OK}`. Muestra qué `k` elige Hyperopt e imprime una reflexión explicando por qué ocurre esto y qué métrica conviene usar en su lugar.

<details>
<summary>Pista</summary>

Recuerda que `trainingCost` (inercia / WSSSE) disminuye de forma monótona al aumentar el número de clusters $k$. Hyperopt solo ve el número `loss` y no sabe que $k$ grande sobreajusta.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej5(self):
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", ["Open", "Close"])
    space = {"k": hp.quniform("k", 2, 8, 1)}

    def objective_cost(params):
        k_val = int(params["k"])
        model = self.clustering.construir_pipeline_kmeans(["Open", "Close"], k=k_val, seed=self.seed).fit(df_bbva)
        return {"loss": float(model.stages[-1].summary.trainingCost), "status": STATUS_OK}

    trials = Trials()
    best = fmin(
        fn=objective_cost,
        space=space,
        algo=tpe.suggest,
        max_evals=7,
        trials=trials,
        rstate=np.random.default_rng(self.seed),
    )
    self.view.mostrar_texto(
        f"Mejor k minimizando trainingCost: {int(best['k'])} (cost={min(trials.losses()):.2f})"
    )
    self.view.mostrar_texto(
        "Reflexión: minimizar trainingCost directamente siempre empuja a Hyperopt hacia el k más grande "
        "que llegue a probar (aquí k=7, cost=14.36), porque la dispersión intraclúster tiende a 0 cuando k -> n. "
        "Para elegir k automáticamente hay que optimizar una métrica que equilibre cohesión y separación "
        "(Silhouette en K-Means) o que penalice complejidad (AIC/BIC en GMM)."
    )
```

**Salida esperada aproximada:**

```text
Ej5
Mejor k minimizando trainingCost: 7 (cost=14.36)
Reflexión: minimizar trainingCost directamente siempre empuja a Hyperopt hacia el k más grande que llegue a probar (aquí k=7, cost=14.36), porque la dispersión intraclúster tiende a 0 cuando k -> n. Para elegir k automáticamente hay que optimizar una métrica que equilibre cohesión y separación (Silhouette en K-Means) o que penalice complejidad (AIC/BIC en GMM).
```

</details>

---

### Ej6 (★★) — Recuperar, ordenar runs de MLflow y recargar el mejor modelo

**Enunciado:**
Crea una función reutilizable en el modelo de tracking (`obtener_runs_ordenadas`) que recupere todas las runs del experimento `kmeans_BBVA_hyperopt_cosine` (generado en el Ej4), descarte las que no tengan la métrica `metrics.silhouette_cosine`, las ordene de mayor a menor e imprima `run_id`, parámetros (`k`, `metrica`) y métricas (`silhouette_cosine`, `training_cost`). Después, carga el `PipelineModel` de la mejor run usando `mlflow.spark.load_model`, verifica `hasSummary` y comprueba cuántas filas predice sobre `BBVA.MC`.

<details>
<summary>Pista</summary>

1. Usa `mlflow.get_experiment_by_name(...)` y `mlflow.search_runs(experiment_ids=[exp.experiment_id])`.
2. Recuerda que la run padre del Ej4 tiene `metrics.silhouette_cosine = NaN`, por lo que `dropna(subset=["metrics.silhouette_cosine"])` la filtra limpiamente.
3. Carga el modelo con `mlflow.spark.load_model(f"runs:/{best_run_id}/model")`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej6(self):
    runs_df = self.tracker.obtener_runs_ordenadas(
        "kmeans_BBVA_hyperopt_cosine",
        metrica="metrics.silhouette_cosine",
        ascendente=False,
    )
    self.view.mostrar_runs_ej6(runs_df)

    best_run_id = runs_df.iloc[0]["run_id"]
    loaded_model = self.tracker.cargar_modelo(best_run_id, artifact_path="model")

    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", ["Open", "Close"])
    n_pred = loaded_model.transform(df_bbva).count()
    has_summary = loaded_model.stages[-1].hasSummary
    self.view.mostrar_texto(
        f"Mejor modelo cargado ({best_run_id[:8]}): hasSummary={has_summary} | filas predichas={n_pred}"
    )
```

**Vista (`src/views/ml_view.py`):**

```python
@staticmethod
def mostrar_runs_ej6(runs_df):
    for _, r in runs_df.iterrows():
        print(
            f"Run ID: {r['run_id'][:8]} | k={r['params.k']} | "
            f"silhouette_cosine={r['metrics.silhouette_cosine']:.4f} | "
            f"training_cost={r['metrics.training_cost']:.2f}"
        )
```

**Salida esperada aproximada:**

```text
Ej6
Run ID: 4e1cd4f6 | k=3 | silhouette_cosine=0.2490 | training_cost=115.14
Run ID: b2f40605 | k=6 | silhouette_cosine=0.1127 | training_cost=58.37
Run ID: d11d3356 | k=4 | silhouette_cosine=-0.1504 | training_cost=68.24
Run ID: 9466067f | k=4 | silhouette_cosine=-0.1504 | training_cost=68.24
Run ID: 5ff77ba2 | k=5 | silhouette_cosine=-0.2010 | training_cost=34.62
Run ID: d65e4118 | k=7 | silhouette_cosine=-0.2851 | training_cost=14.36
Run ID: a8897354 | k=7 | silhouette_cosine=-0.2851 | training_cost=14.36
Mejor modelo cargado (4e1cd4f6): hasSummary=False | filas predichas=535
```

> **Fíjate:** Hyperopt puede evaluar un mismo `k` más de una vez en espacios discretos pequeños (`k=4` y `k=7` aparecen repetidos) y ambos dan exactamente la misma métrica gracias a `seed=42`. Además, al cargar el modelo con `load_model`, `hasSummary` pasa a ser `False`.

</details>

---

### Ej7 (★★) — Feature Store casero en Delta (v1 y v2) y verificación de reproducibilidad

**Enunciado:**
Implementa en `src/models/feature_store.py` dos funciones reutilizables: `guardar_version(df, version)` (añade columna `version` y escribe en Delta `data/lake/features` en modo `append` con `mergeSchema=true` si la tabla ya existe) y `leer_version(version)`.
1. Guarda como **versión 1** las features de `BBVA.MC` `["Open", "Close"]`.
2. Guarda como **versión 2** un conjunto ampliado de `BBVA.MC`: `["Open", "Close", "Rango_Dia", "Variacion_Intradia_Pct", "Log_Volume"]`.
3. Recupera la **versión 1**, reentrena K-Means ($k=3$, `seed=42`) y comprueba mediante `exceptAll` en ambos sentidos que las predicciones coinciden al 100 % con un entrenamiento directo sobre la gold. Imprime una breve explicación sobre por qué esto garantiza la reproducibilidad.

<details>
<summary>Pista</summary>

1. Cuando guardes v2 tras v1 en la misma tabla Delta, v2 tiene columnas adicionales (`Rango_Dia`, `Variacion_Intradia_Pct`, `Log_Volume`), por lo que necesitas `.option("mergeSchema", "true")`.
2. Al leer v1, las columnas exclusivas de v2 vendrán a `NULL`, pero `VectorAssembler(inputCols=["Open", "Close"])` solo lee `Open` y `Close`.
3. Compara `pred_orig.select("Date", "prediction").exceptAll(pred_v1.select("Date", "prediction")).count()` y viceversa.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej7(self):
    cols_v1 = ["Open", "Close"]
    cols_v2 = ["Open", "Close", "Rango_Dia", "Variacion_Intradia_Pct", "Log_Volume"]

    df_v1 = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols_v1)
    df_v2 = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols_v2)

    # Entrenamiento original directo desde gold
    m_orig = self.clustering.construir_pipeline_kmeans(cols_v1, k=3, seed=self.seed).fit(df_v1)
    pred_orig = m_orig.transform(df_v1).select("Date", "prediction")

    # Guardar v1 y v2 en el Feature Store Delta
    self.feature_store.guardar_version(df_v1, version=1)
    self.feature_store.guardar_version(df_v2, version=2)

    # Recuperar v1 y reentrenar con la misma seed
    feat_v1 = self.feature_store.leer_version(1)
    feat_v2 = self.feature_store.leer_version(2)
    m_v1 = self.clustering.construir_pipeline_kmeans(cols_v1, k=3, seed=self.seed).fit(feat_v1)
    pred_v1 = m_v1.transform(feat_v1).select("Date", "prediction")

    dif_1 = pred_orig.exceptAll(pred_v1).count()
    dif_2 = pred_v1.exceptAll(pred_orig).count()

    self.view.mostrar_texto(
        f"Feature Store -> filas v1={feat_v1.count()}, filas v2={feat_v2.count()} | "
        f"diferencias exceptAll: dif_1={dif_1}, dif_2={dif_2} | idénticos={dif_1 == 0 and dif_2 == 0}"
    )
    self.view.mostrar_texto(
        "Reflexión: versionar las features en Delta congela exactamente qué columnas y cálculos se usaron "
        "en cada versión, aunque mañana añadamos nuevas features (v2). Combinado con una seed fija en Spark, "
        "cualquier modelo antiguo puede reconstruirse obteniendo exactamente las mismas asignaciones."
    )
```

**Salida esperada aproximada:**

```text
Ej7
Feature Store -> filas v1=535, filas v2=535 | diferencias exceptAll: dif_1=0, dif_2=0 | idénticos=True
Reflexión: versionar las features en Delta congela exactamente qué columnas y cálculos se usaron en cada versión, aunque mañana añadamos nuevas features (v2). Combinado con una seed fija en Spark, cualquier modelo antiguo puede reconstruirse obteniendo exactamente las mismas asignaciones.
```

</details>

---

## Bloque C — Gaussian Mixture Model (GMM) y Comparación de Algoritmos (★★ / ★★★)

### Ej8 (★★) — Entrenar `GaussianMixture`, inspeccionar `gaussiansDF` y detectar días ambiguos

**Enunciado:**
Entrena un `GaussianMixture` ($k=3$, `seed=42`) dentro de un `Pipeline` (`VectorAssembler → StandardScaler → GaussianMixture`) sobre `BBVA.MC` usando las features de comportamiento intradía `["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]`. Muestra:
1. Los pesos (`weights`), tamaños de cluster (`summary.clusterSizes`) y `summary.logLikelihood`.
2. Las medias y matrices de covarianza (`gaussiansDF`).
3. Los **5 días más ambiguos** (menor probabilidad máxima `Prob_Max`, extraída del vector `probability` con `vector_to_array` y `F.array_max`).

<details>
<summary>Pista</summary>

1. Accede al modelo GMM entrenado con `gmm_stage = model.stages[-1]`.
2. Sus atributos verificados son `gmm_stage.weights`, `gmm_stage.gaussiansDF`, `gmm_stage.summary.clusterSizes` y `gmm_stage.summary.logLikelihood`.
3. Para extraer la probabilidad máxima: `F.array_max(vector_to_array("probability"))` y ordena ascendentemente con `.orderBy("Prob_Max")`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej8(self):
    cols = ["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols)

    pipe = self.clustering.construir_pipeline_gmm(cols, k=3, seed=self.seed, escalar=True)
    model = pipe.fit(df_bbva)
    gmm_stage = model.stages[-1]

    pred = self.clustering.expandir_probabilidades(model.transform(df_bbva), k=3)
    ambiguos = pred.select(
        "Date",
        F.round("Variacion_Intradia_Pct", 3).alias("Var_Intradia_Pct"),
        F.round("Rango_Dia_Pct", 3).alias("Rango_Dia_Pct"),
        "prediction",
        F.round("Prob_Max", 4).alias("Prob_Max"),
    ).orderBy("Prob_Max")

    pesos = [round(w, 4) for w in gmm_stage.weights]
    self.view.mostrar_texto(
        f"GMM (k=3) | pesos={pesos} | tamaños={gmm_stage.summary.clusterSizes} | "
        f"logLikelihood={gmm_stage.summary.logLikelihood:.4f}"
    )
    self.view.mostrar_dataframe(gmm_stage.gaussiansDF, num_filas=3, truncar=False)
    self.view.mostrar_texto("5 días más ambiguos (menor Prob_Max):")
    self.view.mostrar_dataframe(ambiguos, num_filas=5, truncar=False)
```

**Salida esperada aproximada:**

```text
Ej8
GMM (k=3) | pesos=[0.4174, 0.1081, 0.4745] | tamaños=[224, 54, 257] | logLikelihood=-1794.1701
+---------------------------------------------------------------+------------------------------------------------------------------------------------------------------------------------------------------------------+
|mean                                                           |cov                                                                                                                                                   |
+---------------------------------------------------------------+------------------------------------------------------------------------------------------------------------------------------------------------------+
|[-0.5885925092221412,-0.23686555683087326,-0.26485223645708417]|0.37149  -0.22983  -0.09059 \n-0.22983  0.29261  0.13984 \n-0.09059  0.13984  0.32581                                                                |
|[-0.2901760441839083,1.7358445244684169,1.7862405737615616]    |3.44944  -0.47044  -0.25234 \n-0.47044  3.06802  -0.40907 \n-0.25234  -0.40907  1.30968                                                              |
|[0.5838155003355933,-0.18697715161743503,-0.17383720116000437] |0.32631  0.24849  0.11204 \n0.24849  0.37678  0.22894 \n0.11204  0.22894  0.69998                                                                    |
+---------------------------------------------------------------+------------------------------------------------------------------------------------------------------------------------------------------------------+

5 días más ambiguos (menor Prob_Max):
+----------+----------------+-------------+----------+--------+
|Date      |Var_Intradia_Pct|Rango_Dia_Pct|prediction|Prob_Max|
+----------+----------------+-------------+----------+--------+
|2025-02-10|-0.947          |1.55         |2         |0.4877  |
|2025-01-06|3.903           |4.351        |1         |0.5005  |
|2024-10-23|0.395           |1.162        |2         |0.5012  |
|2026-09-25|0.079           |0.993        |0         |0.5014  |
|2025-02-28|0.628           |1.648        |1         |0.5026  |
+----------+----------------+-------------+----------+--------+
```

> **Interpretación:** GMM detecta un grupo minoritario (~10.8 %, 54 días) con alta volatilidad y volumen (medias +1.74 y +1.79 desviaciones típicas) y dos grupos mayoritarios (bajista suave vs alcista suave). Además identifica sesiones genuinamente fronterizas (`Prob_Max ≈ 0.49–0.50`), algo imposible con K-Means.

</details>

---

### Ej9 (★★★) — Selección del número de componentes en GMM mediante AIC y BIC

**Enunciado:**
Sobre el mismo dataset del Ej8 (`BBVA.MC`, $d=3$ features: `Variacion_Intradia_Pct`, `Rango_Dia_Pct`, `Log_Volume`), entrena `GaussianMixture` para $k \in \{2, 3, 4, 5, 6\}$ con `seed=42`. Para cada $k$:
1. Calcula a mano el número de parámetros libres $p = k d + k \frac{d(d+1)}{2} + (k-1)$, el **AIC** ($2p - 2\ell$) y el **BIC** ($p \ln(n) - 2\ell$).
2. Registra cada ejecución en el experimento MLflow `gmm_BBVA_aic_bic` (`log_likelihood`, `aic`, `bic`, `silhouette`).
3. Imprime la tabla comparativa e indica qué $k$ elige BIC frente a AIC y por qué difieren.

<details>
<summary>Pista</summary>

Con $d=3$, cada componente añade $3$ medias + $\frac{3 \cdot 4}{2} = 6$ covarianzas + $1$ peso (menos 1 global), así que $p = 10k - 1$ (`19, 29, 39, 49, 59`). Usa `calcular_aic_bic_gmm(gmm_stage, n_rows, len(cols))`. Menor AIC/BIC es mejor.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej9(self):
    cols = ["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols)
    n_rows = df_bbva.count()
    d_cols = len(cols)

    self.tracker.seleccionar_experimento("gmm_BBVA_aic_bic")
    resultados = []

    for k in range(2, 7):
        with mlflow.start_run(run_name=f"gmm_k{k}"):
            model = self.clustering.construir_pipeline_gmm(cols, k=k, seed=self.seed, escalar=True).fit(df_bbva)
            pred = model.transform(df_bbva)
            g_stage = model.stages[-1]

            n_params, aic, bic = self.clustering.calcular_aic_bic_gmm(g_stage, n_rows, d_cols)
            sil = self.clustering.evaluar_silhouette(pred)
            ll = float(g_stage.summary.logLikelihood)

            mlflow.log_params({"algoritmo": "gmm", "k": k, "num_params": n_params, "seed": self.seed})
            mlflow.log_metrics({"log_likelihood": ll, "aic": aic, "bic": bic, "silhouette": sil})

            resultados.append({
                "k": k, "p": n_params, "ll": ll, "aic": aic, "bic": bic,
                "sil": sil, "sizes": g_stage.summary.clusterSizes,
            })

    self.view.mostrar_tabla_aic_bic(resultados)
    mejor_bic = min(resultados, key=lambda x: x["bic"])
    mejor_aic = min(resultados, key=lambda x: x["aic"])
    self.view.mostrar_texto(
        f"Mejor k por BIC: k={mejor_bic['k']} (BIC={mejor_bic['bic']:.2f}) | "
        f"Mejor k por AIC: k={mejor_aic['k']} (AIC={mejor_aic['aic']:.2f})"
    )
    self.view.mostrar_texto(
        "Reflexión: al subir k, logLikelihood mejora siempre, por lo que AIC (penalización 2p) sigue bajando "
        "hasta k=6. BIC (penalización p*ln(535) ≈ 6.28*p) castiga mucho más los 49-59 parámetros de k=5 y k=6 "
        "y marca un mínimo nítido en k=4, evitando sobreajustar el modelo."
    )
```

**Vista (`src/views/ml_view.py`):**

```python
@staticmethod
def mostrar_tabla_aic_bic(resultados: list[dict]):
    for r in resultados:
        print(
            f"GMM k={r['k']} | p={r['p']:2d} | ll={r['ll']:8.2f} | "
            f"AIC={r['aic']:8.2f} | BIC={r['bic']:8.2f} | sil={r['sil']:.4f} | sizes={r['sizes']}"
        )
```

**Salida esperada aproximada:**

```text
Ej9
GMM k=2 | p=19 | ll=-1950.80 | AIC= 3939.60 | BIC= 4020.97 | sil=0.6199 | sizes=[456, 79]
GMM k=3 | p=29 | ll=-1794.17 | AIC= 3646.34 | BIC= 3770.53 | sil=0.3238 | sizes=[224, 54, 257]
GMM k=4 | p=39 | ll=-1751.36 | AIC= 3580.72 | BIC= 3747.73 | sil=0.2993 | sizes=[34, 129, 259, 113]
GMM k=5 | p=49 | ll=-1737.98 | AIC= 3573.96 | BIC= 3783.79 | sil=0.2794 | sizes=[42, 34, 190, 165, 104]
GMM k=6 | p=59 | ll=-1709.50 | AIC= 3537.01 | BIC= 3789.66 | sil=0.2029 | sizes=[36, 32, 148, 74, 66, 179]
Mejor k por BIC: k=4 (BIC=3747.73) | Mejor k por AIC: k=6 (AIC=3537.01)
Reflexión: al subir k, logLikelihood mejora siempre, por lo que AIC (penalización 2p) sigue bajando hasta k=6. BIC (penalización p*ln(535) ≈ 6.28*p) castiga mucho más los 49-59 parámetros de k=5 y k=6 y marca un mínimo nítido en k=4, evitando sobreajustar el modelo.
```

</details>

---

### Ej10 (★★) — Comparar K-Means vs GaussianMixture en el mismo experimento MLflow

**Enunciado:**
Entrena K-Means ($k=3$) y GaussianMixture ($k=3$) sobre las mismas features escaladas de `BBVA.MC` (`["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]`, `seed=42`) registrando ambos modelos en el **mismo experimento MLflow** (`comparativa_kmeans_vs_gmm_BBVA`). Muestra la Silhouette de cada algoritmo, construye la tabla de contingencia (`crosstab("pred_km", "pred_gmm")`) cruzando por `Date`, e imprime una reflexión sobre en qué discrepan.

<details>
<summary>Pista</summary>

Renombra `prediction` a `pred_km` en un DataFrame y a `pred_gmm` en el otro, haz `.join(..., on="Date")` y llama a `.crosstab("pred_km", "pred_gmm")`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej10(self):
    cols = ["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols)
    self.tracker.seleccionar_experimento("comparativa_kmeans_vs_gmm_BBVA")

    with mlflow.start_run(run_name="kmeans_k3"):
        m_km = self.clustering.construir_pipeline_kmeans(cols, k=3, seed=self.seed).fit(df_bbva)
        p_km = m_km.transform(df_bbva)
        sil_km = self.clustering.evaluar_silhouette(p_km)
        mlflow.log_params({"algoritmo": "kmeans", "k": 3, "seed": self.seed})
        mlflow.log_metric("silhouette", sil_km)

    with mlflow.start_run(run_name="gmm_k3"):
        m_gmm = self.clustering.construir_pipeline_gmm(cols, k=3, seed=self.seed).fit(df_bbva)
        p_gmm = m_gmm.transform(df_bbva)
        sil_gmm = self.clustering.evaluar_silhouette(p_gmm)
        mlflow.log_params({"algoritmo": "gmm", "k": 3, "seed": self.seed})
        mlflow.log_metric("silhouette", sil_gmm)

    cruce = p_km.select("Date", F.col("prediction").alias("pred_km")).join(
        p_gmm.select("Date", F.col("prediction").alias("pred_gmm")), on="Date"
    )
    self.view.mostrar_texto(f"Silhouette KMeans={sil_km:.4f} vs GMM={sil_gmm:.4f}")
    self.view.mostrar_dataframe(cruce.crosstab("pred_km", "pred_gmm"))
    self.view.mostrar_texto(
        "Reflexión: K-Means logra mayor Silhouette euclídea (0.5378 vs 0.3238) porque esa métrica premia "
        "clusters esféricos compactos, que es justo lo que optimiza K-Means. En cambio, la tabla cruzada muestra "
        "que el bloque grande de K-Means (pred_km=2, 363 días) es partido por GMM en dos elipses (pred_gmm=0 y 2, "
        "205 y 158 días) que distinguen dirección alcista vs bajista, reservando pred_gmm=1 para sesiones volátiles."
    )
```

**Salida esperada aproximada:**

```text
Ej10
Silhouette KMeans=0.5378 vs GMM=0.3238
+----------------+---+---+---+
|pred_km_pred_gmm|  0|  1|  2|
+----------------+---+---+---+
|               0|  0| 23| 99|
|               1| 19| 31|  0|
|               2|205|  0|158|
+----------------+---+---+---+
```

</details>

---

### Ej11 (★★★) — «Mini-AutoML» con Hyperopt eligiendo algoritmo e hiperparámetros

**Enunciado:**
Construye un espacio de búsqueda jerárquico con `hp.choice` para que **Hyperopt decida automáticamente el algoritmo (`kmeans` o `gmm`) y sus hiperparámetros**:
- Rama `kmeans`: `k` en `[2..6]` (`hp.quniform`) e `init_mode` en `["k-means||", "random"]` (`hp.choice`).
- Rama `gmm`: `k` en `[2..5]` (`hp.quniform`) y `tol` en `[0.01, 0.001]` (`hp.choice`).

Optimiza Silhouette (`max_evals=8`, `rstate=np.random.default_rng(42)`) sobre `BBVA.MC` (`["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]`), registra cada trial como run anidada en `automl_clustering_BBVA` con manejo seguro de excepciones (`try/except`), y muestra tanto el `best` crudo como el resultado decodificado con **`space_eval`**.

<details>
<summary>Pista</summary>

1. Usa nombres de etiqueta distintos en cada rama (`"km_k"` vs `"gmm_k"`, `"km_init"` vs `"gmm_tol"`).
2. Envuelve `.fit()` y `.evaluate()` en un `try/except`: si un GMM colapsa o falla, etiqueta el error con `mlflow.set_tag("error", ...)` y devuelve `{"loss": 1.0, "status": STATUS_OK}` para no detener `fmin`.
3. Traduce `best_raw` con `space_eval(space, best_raw)`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
from hyperopt import STATUS_OK, Trials, fmin, hp, space_eval, tpe

def ejecutar_ej11(self):
    cols = ["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols)
    self.tracker.seleccionar_experimento("automl_clustering_BBVA")

    space = hp.choice("modelo", [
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

    with mlflow.start_run(run_name="automl_padre"):
        def objective(params):
            tipo = params["tipo"]
            k_val = int(params["k"])
            with mlflow.start_run(run_name=f"{tipo}_k{k_val}", nested=True):
                try:
                    if tipo == "kmeans":
                        pipe = self.clustering.construir_pipeline_kmeans(
                            cols, k=k_val, init_mode=params["init_mode"], seed=self.seed
                        )
                        mlflow.log_params({"algoritmo": "kmeans", "k": k_val, "init_mode": params["init_mode"]})
                    else:
                        pipe = self.clustering.construir_pipeline_gmm(
                            cols, k=k_val, tol=params["tol"], seed=self.seed
                        )
                        mlflow.log_params({"algoritmo": "gmm", "k": k_val, "tol": params["tol"]})

                    model = pipe.fit(df_bbva)
                    sil = self.clustering.evaluar_silhouette(model.transform(df_bbva))
                    mlflow.log_metric("silhouette", sil)
                    return {"loss": -sil, "status": STATUS_OK}
                except Exception as err:
                    mlflow.set_tag("error", str(err)[:200])
                    return {"loss": 1.0, "status": STATUS_OK}

        trials = Trials()
        best_raw = fmin(
            fn=objective,
            space=space,
            algo=tpe.suggest,
            max_evals=8,
            trials=trials,
            rstate=np.random.default_rng(self.seed),
        )
        best_decoded = space_eval(space, best_raw)
        best_sil = float(-min(trials.losses()))
        mlflow.log_param("best_algoritmo", best_decoded["tipo"])
        mlflow.log_param("best_k", int(best_decoded["k"]))
        mlflow.log_metric("best_silhouette", best_sil)

    self.view.mostrar_texto(f"Best crudo (índices hp.choice): {best_raw}")
    self.view.mostrar_texto(f"Best decodificado (space_eval): {best_decoded} | best_silhouette={best_sil:.4f}")
```

**Salida esperada aproximada:**

```text
Ej11
Best crudo (índices hp.choice): {'km_init': np.int64(0), 'km_k': np.float64(2.0), 'modelo': np.int64(0)}
Best decodificado (space_eval): {'init_mode': 'k-means||', 'k': 2.0, 'tipo': 'kmeans'} | best_silhouette=0.6399
```

</details>

---

## Bloque D — Multi-experimento, Interpretación de Negocio y Power BI (★★ / ★★★)

### Ej12 (★★) — Segundo experimento con otra empresa (`ITX.MC`) y mejor run por experimento

**Enunciado:**
Repite la búsqueda Hyperopt + MLflow ($k \in [2..6]$, `max_evals=5`, `seed=42`) sobre otra empresa de la capa `gold` (**Inditex**, `ITX.MC`) usando `["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]` y guárdala en un experimento separado llamado `kmeans_ITX_intradia`. Después, lista todos los experimentos disponibles en MLflow (`mlflow.search_experiments()`) y muestra, para cada uno, su mejor run según su métrica Silhouette. Imprime una reflexión sobre la utilidad de separar experimentos.

<details>
<summary>Pista</summary>

1. Usa `mlflow.search_experiments()` (recuerda que `list_experiments()` no existe en MLflow 3.x) y omite `"Default"`.
2. Como distintos experimentos pueden haber registrado `metrics.silhouette` o `metrics.silhouette_cosine`, busca dinámicamente la columna `[c for c in runs.columns if c.startswith("metrics.silhouette")]`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej12(self):
    cols = ["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
    df_itx = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "ITX.MC", cols)
    self.tracker.seleccionar_experimento("kmeans_ITX_intradia")

    space = {"k": hp.quniform("k", 2, 6, 1)}
    with mlflow.start_run(run_name="hyperopt_itx"):
        def objective(params):
            k_val = int(params["k"])
            with mlflow.start_run(run_name=f"itx_k{k_val}", nested=True):
                model = self.clustering.construir_pipeline_kmeans(cols, k=k_val, seed=self.seed).fit(df_itx)
                sil = self.clustering.evaluar_silhouette(model.transform(df_itx))
                mlflow.log_params({"algoritmo": "kmeans", "ticker": "ITX.MC", "k": k_val})
                mlflow.log_metric("silhouette", sil)
                return {"loss": -sil, "status": STATUS_OK}

        fmin(
            fn=objective,
            space=space,
            algo=tpe.suggest,
            max_evals=5,
            trials=Trials(),
            rstate=np.random.default_rng(self.seed),
        )

    resumen_exps = []
    for exp in self.tracker.listar_experimentos():
        runs = mlflow.search_runs(experiment_ids=[exp.experiment_id])
        metric_cols = [c for c in runs.columns if c.startswith("metrics.silhouette")]
        if not metric_cols:
            continue
        col_m = metric_cols[0]
        valid = runs.dropna(subset=[col_m]).sort_values(by=col_m, ascending=False)
        if not valid.empty:
            top = valid.iloc[0]
            resumen_exps.append((exp.name, top["run_id"][:8], col_m, float(top[col_m])))

    for nombre, rid, col_m, val in resumen_exps:
        self.view.mostrar_texto(f"Experimento: {nombre:32s} | best run={rid} | {col_m}={val:.4f}")

    self.view.mostrar_texto(
        "Reflexión: separar por experimentos (p. ej. por empresa o conjunto de features) evita mezclar "
        "métricas obtenidas sobre datasets distintos, que no son directamente comparables entre sí, y permite "
        "identificar limpiamente la mejor configuración para cada problema."
    )
```

**Salida esperada aproximada (tras haber ejecutado los ejercicios previos):**

```text
Ej12
Experimento: kmeans_ITX_intradia              | best run=907d5d5c | metrics.silhouette=0.5132
Experimento: automl_clustering_BBVA           | best run=6902c907 | metrics.silhouette=0.6399
Experimento: comparativa_kmeans_vs_gmm_BBVA   | best run=e25cf3d5 | metrics.silhouette=0.5378
Experimento: gmm_BBVA_aic_bic                 | best run=165a41a2 | metrics.silhouette=0.6199
Experimento: kmeans_BBVA_hyperopt_cosine      | best run=4e1cd4f6 | metrics.silhouette_cosine=0.2490
Experimento: kmeans_BBVA_ej1                  | best run=ac9eb266 | metrics.silhouette=0.7942
```

</details>

---

### Ej13 (★★★) — Perfilado e interpretación bursátil de clusters (días alcistas, bajistas y volátiles)

**Enunciado:**
Sobre `BBVA.MC`, construye las 4 features derivadas `["Retorno_Diario_Pct", "Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]` (limpiando el `NULL` del primer día provocado por `F.lag`). Entrena K-Means ($k=4$, `seed=42`, escalado), calcula el perfil medio por cluster (`groupBy("prediction")`), asigna a cada cluster una etiqueta legible de régimen de mercado usando `F.when(...)` y muestra el resumen interpretado por consola.

<details>
<summary>Pista</summary>

1. `preparar_datos_empresa` ya calcula `Retorno_Diario_Pct`, `Rango_Dia_Pct` y `Log_Volume` y hace `dropna`, dejando 534 sesiones válidas.
2. Primero observa el perfil numérico de los 4 clusters (`prediction = 0, 1, 2, 3`) para comprobar cuál corresponde a días tranquilos, alcistas fuertes, bajistas y picos de volumen, y luego añade la columna `Regimen_Mercado`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Modelo (`src/models/ml_clustering.py` — añadir método):**

```python
def etiquetar_regimen_bbva_k4(self, df_pred: DataFrame) -> DataFrame:
    """Asigna nombres de negocio a los 4 clusters obtenidos con seed=42 sobre BBVA."""
    return df_pred.withColumn(
        "Regimen_Mercado",
        F.when(F.col("prediction") == 0, "Tranquilo / Alcista suave")
         .when(F.col("prediction") == 1, "Volumen institucional alto")
         .when(F.col("prediction") == 2, "Bajista")
         .when(F.col("prediction") == 3, "Alcista fuerte y volátil")
         .otherwise("Sin clasificar"),
    )
```

**Controlador (`src/controllers/ml_controller.py`):**

```python
def ejecutar_ej13(self):
    cols = ["Retorno_Diario_Pct", "Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols)

    model = self.clustering.construir_pipeline_kmeans(cols, k=4, seed=self.seed, escalar=True).fit(df_bbva)
    pred = self.clustering.etiquetar_regimen_bbva_k4(model.transform(df_bbva))

    perfil = (
        pred.groupBy("prediction", "Regimen_Mercado")
        .agg(
            F.count("*").alias("Dias"),
            F.round(F.avg("Retorno_Diario_Pct"), 3).alias("Media_Retorno_Pct"),
            F.round(F.avg("Variacion_Intradia_Pct"), 3).alias("Media_Intradia_Pct"),
            F.round(F.avg("Rango_Dia_Pct"), 3).alias("Media_Rango_Pct"),
            F.round(F.avg("Log_Volume"), 3).alias("Media_Log_Vol"),
        )
        .orderBy("prediction")
    )
    self.view.mostrar_dataframe(perfil, num_filas=10, truncar=False)
```

**Salida esperada aproximada:**

```text
Ej13
+----------+--------------------------+----+-----------------+------------------+---------------+-------------+
|prediction|Regimen_Mercado           |Dias|Media_Retorno_Pct|Media_Intradia_Pct|Media_Rango_Pct|Media_Log_Vol|
+----------+--------------------------+----+-----------------+------------------+---------------+-------------+
|0         |Tranquilo / Alcista suave |330 |0.57             |0.471             |1.788          |15.777       |
|1         |Volumen institucional alto|30  |-0.231           |0.213             |2.46           |17.211       |
|2         |Bajista                   |115 |-2.099           |-1.666            |2.942          |16.091       |
|3         |Alcista fuerte y volátil  |59  |2.908            |2.299             |3.908          |16.366       |
+----------+--------------------------+----+-----------------+------------------+---------------+-------------+
```

> **Interpretación:** el mercado de BBVA pasa el ~62 % del tiempo en régimen tranquilo/alcista suave (330 días), sufre caídas relevantes un ~22 % de los días (115 días, retorno medio `-2.10 %`), registra fuertes rallies volátiles un ~11 % (59 días, `+2.91 %`, rango `3.91 %`) y presenta 30 jornadas atípicas de altísimo volumen negociado (`Log_Vol = 17.21`, equivalente a ~30M de acciones).

</details>

---

### Ej14 (★★★) — Exportar predicciones de GMM a Parquet limpio (`coalesce(1)`) para Power BI

**Enunciado:**
Entrena el modelo `GaussianMixture` ($k=3$, `seed=42`) sobre `BBVA.MC` (`["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]`), expande el vector `probability` a columnas escalares (`Prob_Max`, `Prob_C0`, `Prob_C1`, `Prob_C2`), elimina cualquier columna `VectorUDT` (`features_raw`, `features`, `probability`) conservando las claves `Date` y `Ticker`, y exporta el resultado en un **único fichero Parquet** (`coalesce(1)`) en `data/export/ml/clusters_bbva`. Finalmente, lee de vuelta ese Parquet, imprime su esquema (`printSchema`), las 5 primeras filas y comprueba cuántos archivos `.parquet` existen en la carpeta.

<details>
<summary>Pista</summary>

1. Usa `expandir_probabilidades(pred, k=3)` y haz un `.select(...)` explícito con `F.round(..., 4)` para que Power BI reciba únicamente tipos `date`, `string`, `integer` y `double`.
2. Exporta con `.coalesce(1).write.mode("overwrite").parquet(EXPORT_PATH_ML)`.
3. Comprueba el número de ficheros con `len(list(Path(EXPORT_PATH_ML).glob("*.parquet")))`.

</details>

<details>
<summary>Solución completa (MVC) y salida esperada</summary>

**Modelo (`src/models/ml_clustering.py` — añadir método):**

```python
def exportar_clusters_pbi(self, df_pred: DataFrame, k: int, ruta_destino: str):
    """Prepara tabla sin VectorUDT y la exporta en un único Parquet para Power BI."""
    df_probs = self.expandir_probabilidades(df_pred, k=k)
    cols_prob = [F.round(f"Prob_C{i}", 4).alias(f"Prob_C{i}") for i in range(k)]

    df_limpio = df_probs.select(
        "Date",
        "Ticker",
        F.round("Variacion_Intradia_Pct", 4).alias("Variacion_Intradia_Pct"),
        F.round("Rango_Dia_Pct", 4).alias("Rango_Dia_Pct"),
        F.round("Log_Volume", 4).alias("Log_Volume"),
        F.col("prediction").alias("Cluster_GMM"),
        F.round("Prob_Max", 4).alias("Prob_Max"),
        *cols_prob,
    )
    df_limpio.coalesce(1).write.mode("overwrite").parquet(ruta_destino)
```

**Controlador (`src/controllers/ml_controller.py`):**

```python
from pathlib import Path

def ejecutar_ej14(self):
    cols = ["Variacion_Intradia_Pct", "Rango_Dia_Pct", "Log_Volume"]
    df_bbva = self.clustering.preparar_datos_empresa(GOLD_PATH_HECHO, "BBVA.MC", cols)

    model = self.clustering.construir_pipeline_gmm(cols, k=3, seed=self.seed, escalar=True).fit(df_bbva)
    pred = model.transform(df_bbva)

    self.clustering.exportar_clusters_pbi(pred, k=3, ruta_destino=EXPORT_PATH_ML)

    df_check = self.spark.read.parquet(EXPORT_PATH_ML)
    n_ficheros = len(list(Path(EXPORT_PATH_ML).glob("*.parquet")))

    df_check.printSchema()
    self.view.mostrar_dataframe(df_check, num_filas=5, truncar=False)
    self.view.mostrar_texto(f"Ficheros .parquet exportados: {n_ficheros} | filas totales: {df_check.count()}")
```

**Salida esperada aproximada:**

```text
Ej14
root
 |-- Date: date (nullable = true)
 |-- Ticker: string (nullable = true)
 |-- Variacion_Intradia_Pct: double (nullable = true)
 |-- Rango_Dia_Pct: double (nullable = true)
 |-- Log_Volume: double (nullable = true)
 |-- Cluster_GMM: integer (nullable = true)
 |-- Prob_Max: double (nullable = true)
 |-- Prob_C0: double (nullable = true)
 |-- Prob_C1: double (nullable = true)
 |-- Prob_C2: double (nullable = true)

+----------+-------+----------------------+-------------+----------+-----------+--------+-------+-------+-------+
|Date      |Ticker |Variacion_Intradia_Pct|Rango_Dia_Pct|Log_Volume|Cluster_GMM|Prob_Max|Prob_C0|Prob_C1|Prob_C2|
+----------+-------+----------------------+-------------+----------+-----------+--------+-------+-------+-------+
|2026-08-24|BBVA.MC|1.4569                |1.7807       |15.2797   |2          |0.9942  |0.0056 |2.0E-4 |0.9942 |
|2026-09-25|BBVA.MC|0.0794                |0.9929       |15.5245   |0          |0.5014  |0.5014 |1.0E-4 |0.4985 |
|2026-08-21|BBVA.MC|0.7305                |0.8523       |16.0228   |0          |0.572   |0.572  |0.0035 |0.4245 |
|2026-09-30|BBVA.MC|-1.4694               |2.502        |16.0225   |0          |0.9986  |0.9986 |0.0014 |0.0    |
|2026-09-23|BBVA.MC|-0.8765               |1.992        |15.5257   |0          |0.9937  |0.9937 |2.0E-4 |0.0061 |
+----------+-------+----------------------+-------------+----------+-----------+--------+-------+-------+-------+
Ficheros .parquet exportados: 1 | filas totales: 535
```

> **Conexión con Power BI (Bloque 2):** una vez importado este Parquet con el conector *Carpeta* en Power BI Desktop, relaciona `Date` con `dim_fecha[Date]` y `Ticker` con `dim_empresa[Ticker]`. Ya puedes pintar un gráfico de dispersión (`Variacion_Intradia_Pct` vs `Rango_Dia_Pct`) coloreado por `Cluster_GMM` y usar `Prob_Max` en un segmentador para filtrar solo los días con asignación de alta confianza (`> 0.80`) o inspeccionar los días dudosos (`< 0.60`).

</details>
