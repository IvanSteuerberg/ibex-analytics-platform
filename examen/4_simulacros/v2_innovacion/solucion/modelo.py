"""Funciones reutilizables (modelo) del simulacro v2. main.py solo las llama y muestra resultados."""
import os

os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")   # MLflow 3.x: permitir file:///.../mlruns
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow
import numpy as np
from delta.tables import DeltaTable
from hyperopt import STATUS_OK, Trials, fmin, hp, tpe
from pyspark.ml import Pipeline
from pyspark.ml.clustering import GaussianMixture, KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import Imputer, SQLTransformer, StandardScaler, VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DateType, DoubleType, IntegerType, StringType, StructField,
                               StructType)

# ---------------------------------------------------------------- Ej1: esquema y carga

ESQUEMA = StructType([
    StructField("empresa_id", StringType(), False),
    StructField("nombre", StringType(), True),
    StructField("sector", StringType(), True),
    StructField("sede", StructType([                       # objeto anidado -> StructType dentro
        StructField("pais", StringType(), True),
        StructField("ciudad", StringType(), True),
    ]), True),
    StructField("fecha_alta", DateType(), True),            # viene como "dd/MM/yyyy" -> option dateFormat
    StructField("anio", IntegerType(), False),
    StructField("ingresos", DoubleType(), True),
    StructField("inversion_innovacion", DoubleType(), True),
    StructField("empleados", IntegerType(), True),
    StructField("patentes", IntegerType(), True),
    StructField("tecnologias", ArrayType(StringType()), True),  # lista JSON -> ArrayType
])


def cargar_json(spark, ruta: str) -> DataFrame:
    return (spark.read.schema(ESQUEMA)
            .option("dateFormat", "dd/MM/yyyy")
            .option("mode", "FAILFAST")      # si algo no encaja con el esquema, error en vez de nulls silenciosos
            .json(ruta))


def exportar_csv_para_revisar(df: DataFrame, ruta: str):
    """CSV no admite struct ni array: hay que aplanar sede y convertir el array en texto."""
    plano = (df.withColumn("pais", F.col("sede.pais"))
               .withColumn("ciudad", F.col("sede.ciudad"))
               .withColumn("tecnologias", F.concat_ws("|", "tecnologias"))
               .drop("sede"))
    plano.coalesce(1).write.mode("overwrite").option("header", True).option("sep", ";").csv(ruta)


# ---------------------------------------------------------------- Ej2: limpieza

def limpiar(df: DataFrame) -> DataFrame:
    """Sin duplicados exactos, sector normalizado y sede aplanada. Los nulos se dejan (los trata el Imputer)."""
    return (df.dropDuplicates()
              .withColumn("sector", F.initcap(F.trim(F.col("sector"))))
              .withColumn("pais", F.col("sede.pais"))
              .withColumn("ciudad", F.col("sede.ciudad"))
              .drop("sede"))


def contar_nulos(df: DataFrame) -> DataFrame:
    return df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])


# ---------------------------------------------------------------- Ej3: columna condicional

def anadir_inversion_calculando(df: DataFrame) -> DataFrame:
    """x2 si < 100, /2 si > 100. Exactamente 100 se queda igual y null sigue siendo null."""
    inv = F.col("inversion_innovacion")
    return df.withColumn("inversion_innovacion_calculando",
                         F.when(inv < 100, inv * 2)
                          .when(inv > 100, inv / 2)
                          .otherwise(inv))


def caso_regla(df: DataFrame) -> DataFrame:
    inv = F.col("inversion_innovacion")
    return df.withColumn("caso", F.when(inv.isNull(), "null")
                                  .when(inv < 100, "< 100 (x2)")
                                  .when(inv > 100, "> 100 (/2)")
                                  .otherwise("= 100 (igual)"))


# ---------------------------------------------------------------- Ej4: correlación y features

def derivadas() -> SQLTransformer:
    """Variables derivadas como etapa de Spark ML, para poder meterlas en la tubería del Ej6.
    Es una función y no una constante: las etapas de Spark ML necesitan una SparkSession ya creada."""
    return SQLTransformer(statement="""
        SELECT *,
               inversion_innovacion / ingresos * 100 AS intensidad_id,
               patentes / empleados * 1000           AS patentes_mil_empleados,
               log10(ingresos)                       AS log_ingresos
        FROM __THIS__""")

CANDIDATAS = ["ingresos", "inversion_innovacion", "empleados", "patentes", "intensidad_id", "patentes_mil_empleados"]
# Elegidas tras el Ej4: una de tamaño (ingresos, en log por su asimetría), una de esfuerzo innovador
# (intensidad) y una de resultado (patentes por empleado). Se descartan empleados (r=0,89 con ingresos)
# y los valores absolutos de inversión y patentes (r=0,88 entre ellas, y ambas dependen del tamaño).
FEATURES = ["log_ingresos", "intensidad_id", "patentes_mil_empleados"]


def matriz_correlacion(df: DataFrame, columnas: list) -> np.ndarray:
    """Pearson entre columnas. handleInvalid='skip' descarta las filas con algún nulo."""
    vec = VectorAssembler(inputCols=columnas, outputCol="vec", handleInvalid="skip").transform(df)
    return Correlation.corr(vec, "vec").head()[0].toArray()


def pares_redundantes(matriz: np.ndarray, columnas: list, umbral: float = 0.85) -> list:
    return [(columnas[i], columnas[j], round(float(matriz[i, j]), 2))
            for i in range(len(columnas)) for j in range(i + 1, len(columnas))
            if abs(matriz[i, j]) >= umbral]


# ---------------------------------------------------------------- Ej5 y Ej6: clustering

SEED = 42
IMPUTADAS = [f"{c}_imp" for c in FEATURES]


def etapas_preparacion() -> list:
    """Todos los pasos previos al modelo, en orden. Se reutilizan en el Ej5 y en la tubería del Ej6."""
    return [
        derivadas(),                                                               # columnas derivadas
        Imputer(inputCols=FEATURES, outputCols=IMPUTADAS, strategy="median"),     # nulos -> mediana
        VectorAssembler(inputCols=IMPUTADAS, outputCol="features_raw"),            # columnas -> vector
        StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
    ]


def crear_modelo(algoritmo: str, k: int):
    if algoritmo == "kmeans":
        return KMeans(featuresCol="features", k=k, seed=1)
    return GaussianMixture(featuresCol="features", k=k, seed=1)


def otra_metrica(modelo_entrenado, algoritmo: str) -> tuple:
    """Métrica distinta a silhouette: coste (WSSSE) en KMeans, log-verosimilitud en GaussianMixture."""
    if algoritmo == "kmeans":
        return "training_cost", modelo_entrenado.summary.trainingCost
    return "log_likelihood", modelo_entrenado.summary.logLikelihood


def silhouette(predicciones: DataFrame) -> float:
    return ClusteringEvaluator(featuresCol="features", predictionCol="prediction",
                               metricName="silhouette").evaluate(predicciones)


ALGORITMOS = ["kmeans", "gmm"]


def optimizar(df_preparado: DataFrame, experimento: str, max_evals: int = 15) -> dict:
    """Hyperopt elige algoritmo (KMeans o GaussianMixture) y k (2..8). Cada intento es una run de MLflow."""
    mlflow.set_experiment(experimento)
    space = {"algoritmo": hp.choice("algoritmo", ALGORITMOS), "k": hp.quniform("k", 2, 8, 1)}

    def objetivo(params):
        algoritmo, k = params["algoritmo"], int(params["k"])
        with mlflow.start_run():
            modelo = crear_modelo(algoritmo, k).fit(df_preparado)
            s = silhouette(modelo.transform(df_preparado))
            nombre, valor = otra_metrica(modelo, algoritmo)
            mlflow.log_params({"algoritmo": algoritmo, "k": k, "seed": 1, "features": ",".join(FEATURES)})
            mlflow.log_metrics({"silhouette": s, nombre: valor})
        return {"loss": -s, "status": STATUS_OK}

    best = fmin(objetivo, space, algo=tpe.suggest, max_evals=max_evals, trials=Trials(),
                rstate=np.random.default_rng(SEED))
    # Ojo: para hp.choice, fmin devuelve el ÍNDICE de la opción, no el valor
    return {"algoritmo": ALGORITMOS[best["algoritmo"]], "k": int(best["k"])}


def tuberia_completa(algoritmo: str, k: int) -> Pipeline:
    return Pipeline(stages=etapas_preparacion() + [crear_modelo(algoritmo, k)])


def perfil_clusters(predicciones: DataFrame) -> DataFrame:
    return (predicciones.groupBy("prediction")
            .agg(F.count("*").alias("empresas"),
                 F.round(F.avg("ingresos"), 0).alias("ingresos_medios"),
                 F.round(F.avg("intensidad_id"), 1).alias("intensidad_id_pct"),
                 F.round(F.avg("patentes_mil_empleados"), 1).alias("patentes_mil_emp"))
            .orderBy("prediction"))


# ---------------------------------------------------------------- Ej7 (opcional): Delta

CLAVE = ["empresa_id", "anio"]


def escribir_delta(df: DataFrame, ruta: str):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(ruta)


def leer_delta(spark, ruta: str, version: int = None) -> DataFrame:
    lector = spark.read.format("delta")
    if version is not None:
        lector = lector.option("versionAsOf", version)
    return lector.load(ruta)


def merge_upsert(spark, nuevos: DataFrame, ruta: str):
    """Actualiza las filas cuya clave ya existe (correcciones) e inserta las nuevas."""
    condicion = " AND ".join(f"d.{c} = n.{c}" for c in CLAVE)
    (DeltaTable.forPath(spark, ruta).alias("d")
        .merge(nuevos.alias("n"), condicion)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())


def historial(spark, ruta: str) -> DataFrame:
    return (DeltaTable.forPath(spark, ruta).history()
            .select("version", "operation", F.col("operationMetrics.numTargetRowsInserted").alias("insertadas"),
                    F.col("operationMetrics.numTargetRowsUpdated").alias("actualizadas"))
            .orderBy("version"))


# ---------------------------------------------------------------- Ej8 (opcional): DBSCAN

def dbscan_sklearn(df_preparado: DataFrame, eps: float, min_samples: int):
    """DBSCAN no existe en Spark ML: se pasan las features escaladas a numpy y se usa scikit-learn."""
    from sklearn.cluster import DBSCAN
    pdf = df_preparado.select("empresa_id", "sector", "features").toPandas()
    X = np.array([v.toArray() for v in pdf["features"]])
    pdf["cluster"] = DBSCAN(eps=eps, min_samples=min_samples).fit_predict(X)   # -1 = ruido
    return pdf.drop(columns="features")
