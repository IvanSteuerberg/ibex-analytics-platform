"""Soluciones a las 16 preguntas de examen de la profesora, en script plano (sin MVC).

Antes, una sola vez (crea los JSON de práctica a partir de la gold):
    python examen/2_preguntas_profe/preparar_datos.py
Después, desde la raíz del repo y con el entorno aplicacion2026:
    python examen/2_preguntas_profe/soluciones.py

Los ejercicios 10, 11 y 12 son de Power BI: están en enunciados.md.
Las salidas (tabla Delta y mlruns) van a examen/2_preguntas_profe/salida/.
"""
import os
import random
import shutil
import sys
from pathlib import Path

os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")   # MLflow 3 avisa si se usa la carpeta mlruns local
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")    # quita un mensaje informativo de MLflow

import mlflow
import mlflow.spark
import numpy as np
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from hyperopt import STATUS_OK, Trials, fmin, hp, tpe
from pyspark.ml import Pipeline
from pyspark.ml.clustering import GaussianMixture, KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DoubleType, LongType, StringType, StructField, StructType

# ---------------------------------------------------------------- configuración
AQUI = Path(__file__).resolve().parent
COTIZACIONES = (AQUI / "datos" / "cotizaciones.json").as_posix()
EMPRESAS = (AQUI / "datos" / "empresas.json").as_posix()
SALIDA = AQUI / "salida"
DELTA_COTIZACIONES = (SALIDA / "delta_cotizaciones").as_posix()
MLRUNS = SALIDA / "mlruns"

SEED = 42
random.seed(SEED)       # azar del módulo random de Python
np.random.seed(SEED)    # azar de NumPy (Spark no lo usa: cada algoritmo de Spark lleva su propia seed)


def crear_spark() -> SparkSession:
    """SparkSession local con Delta Lake (lo mismo que en la P1)."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    if "JAVA_HOME" not in os.environ and os.path.exists(os.path.join(sys.prefix, "Library", "bin", "java.exe")):
        os.environ["JAVA_HOME"] = os.path.join(sys.prefix, "Library")
    builder = (SparkSession.builder.appName("PreguntasExamen").master("local[*]")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    # En Windows, al cerrar, Spark no puede borrar su carpeta temporal y escupe un error largo (inofensivo)
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.spark.util.ShutdownHookManager", jvm.org.apache.logging.log4j.Level.OFF)
    return spark


spark = crear_spark()
SALIDA.mkdir(exist_ok=True)

# ============================================================================ Ej1
# Define un StructType de forma que se carguen los datos con el tipo correcto en
# todas sus columnas y carga el fichero con él. Muestra el esquema y 5 filas.
print("Ej1")
esquema = StructType([
    StructField("Ticker", StringType(), True),
    StructField("Fecha", DateType(), True),      # en el fichero es texto dd/MM/yyyy -> dateFormat
    StructField("Sector", StringType(), True),
    StructField("Open", DoubleType(), True),
    StructField("High", DoubleType(), True),
    StructField("Low", DoubleType(), True),
    StructField("Close", DoubleType(), True),
    StructField("Volume", LongType(), True),     # entero grande: LongType mejor que IntegerType
])
df = (spark.read.schema(esquema)
      .option("dateFormat", "dd/MM/yyyy")        # sin esto, Fecha saldría NULL (el formato no es ISO)
      .json(COTIZACIONES))
df.printSchema()
df.show(5)
# Comprobación útil: si el esquema no encaja, Spark NO falla, pone NULL. Cuenta nulos en la fecha:
print("Filas con Fecha nula:", df.filter(F.col("Fecha").isNull()).count())

# ============================================================================ Ej2
# Guarda los datos en una tabla Delta. Elimina las sesiones con Close < 1 (penny stocks),
# muestra cuántas filas había antes y cuántas quedan, y el historial de la tabla.
print("Ej2")
shutil.rmtree(DELTA_COTIZACIONES, ignore_errors=True)   # para que el historial empiece limpio cada vez
df.write.format("delta").mode("overwrite").save(DELTA_COTIZACIONES)
antes = spark.read.format("delta").load(DELTA_COTIZACIONES).count()
tabla = DeltaTable.forPath(spark, DELTA_COTIZACIONES)
tabla.delete(F.col("Close") < 1)                        # también vale la cadena "Close < 1"
despues = spark.read.format("delta").load(DELTA_COTIZACIONES).count()
print(f"Filas antes: {antes} | filas después: {despues} | eliminadas: {antes - despues}")
tabla.history().select("version", "timestamp", "operation", "operationParameters").show(truncate=False)
# Extra (simulacro v3): volver a la versión anterior sin perder el historial
# tabla.restoreToVersion(0)
# Leer una versión antigua sin restaurar:
# spark.read.format("delta").option("versionAsOf", 0).load(DELTA_COTIZACIONES)

# ============================================================================ Ej3
# Close_ajustado: +10 % si Volume < 100.000; -5 % si Volume > 10.000.000; si no, igual.
print("Ej3")
df3 = df.withColumn(
    "Close_ajustado",
    F.when(F.col("Volume") < 100_000, F.col("Close") * 1.10)
     .when(F.col("Volume") > 10_000_000, F.col("Close") * 0.95)
     .otherwise(F.col("Close")),
)
df3.select("Volume", "Close", "Close_ajustado").show(10)
# Comprobación (no la piden): en las 10 primeras filas puede no salir ningún caso; cuenta cuántas hay de cada tipo
(df3.withColumn("caso", F.when(F.col("Volume") < 100_000, "baja liquidez (+10%)")
                         .when(F.col("Volume") > 10_000_000, "alta liquidez (-5%)")
                         .otherwise("sin cambio"))
    .groupBy("caso").count().show())

# ============================================================================ Ej4
# Para cada ticker: media, máximo y mínimo de Close con alias media, maximo, minimo.
print("Ej4")
(df.groupBy("Ticker")
   .agg(F.avg("Close").alias("media"),
        F.max("Close").alias("maximo"),
        F.min("Close").alias("minimo"))
   .orderBy("Ticker")
   .show(50))

# ============================================================================ Ej5
# Variación del precio respecto al día anterior. Si |variación| > 300 se muestra el
# valor; si no, un guion "-".
print("Ej5")
por_ticker = Window.partitionBy("Ticker").orderBy("Fecha")   # "día anterior" de LA MISMA empresa
variacion = F.col("Close") - F.lag("Close").over(por_ticker)
df5 = df.withColumn(
    "variacion",
    F.when(F.abs(variacion) > 300, F.round(variacion, 2).cast("string"))   # string: la columna mezcla números y "-"
     .otherwise(F.lit("-")),
)
df5.select("Ticker", "Fecha", "Close", "variacion").show(10)
print("Filas con |variación| > 300:", df5.filter(F.col("variacion") != "-").count(),
      "(con precios del IBEX de 1-100 € no pasa nunca; en el examen el umbral irá con sus datos)")

# ============================================================================ Ej6
# Columna con el mes de la fecha.
print("Ej6")
(df.withColumn("mes", F.month("Fecha"))                      # número 1-12
   .withColumn("nombre_mes", F.date_format("Fecha", "MMMM"))  # nombre (en inglés con el locale por defecto)
   .select("Ticker", "Fecha", "mes", "nombre_mes")
   .show(5))

# ============================================================================ Ej7
# resumen_sectores: por sector, media de las ventas y número de empresas registradas.
# Nuestros datos no tienen ventas: practicamos con MarketCap (capitalización) del fichero de empresas.
print("Ej7")
empresas = spark.read.json(EMPRESAS)   # aquí basta con inferir el esquema
resumen_sectores = (empresas.groupBy("Sector")
                    .agg(F.avg("MarketCap").alias("media_ventas"),
                         F.countDistinct("Ticker").alias("num_empresas"),
                         # Extra que mencionó la profesora: cuartiles
                         F.percentile_approx("MarketCap", [0.25, 0.5, 0.75]).alias("cuartiles"))
                    .orderBy(F.desc("media_ventas")))
resumen_sectores.show(truncate=False)

# ============================================================================ Ej8
# Dado DATOS (Ticker, Fecha, Open, Close): solo BBVA, de más reciente a más antigua.
print("Ej8")
datos = df.select("Ticker", "Fecha", "Open", "Close")
bbva = datos.filter(F.col("Ticker") == "BBVA.MC").orderBy(F.col("Fecha").desc())
bbva.show(5)

# ============================================================================ Ej9
# rentabilidad = (Close - Close día anterior) / Close día anterior * 100, ordenando por fecha.
# Mostrar los 5 días de mayor subida y los 5 de mayor bajada.
print("Ej9")
anterior = F.lag("Close").over(por_ticker)
df9 = (df.withColumn("rentabilidad", (F.col("Close") - anterior) / anterior * 100)
         .filter(F.col("rentabilidad").isNotNull()))          # el primer día de cada empresa no tiene anterior
print("5 mayores subidas")
df9.orderBy(F.desc("rentabilidad")).select("Ticker", "Fecha", "Close", "rentabilidad").show(5)
print("5 mayores bajadas")
df9.orderBy(F.asc("rentabilidad")).select("Ticker", "Fecha", "Close", "rentabilidad").show(5)

# Ej10, Ej11, Ej12 -> Power BI (ver enunciados.md)

# ============================================================================ Ej13
# k = 2 y dos variables: KMeans y GaussianMixture. Comparar resultados.
print("Ej13")
# Dos variables con sentido: rentabilidad intradía y amplitud del día (ambas en %)
df13 = (df.withColumn("Retorno", (F.col("Close") - F.col("Open")) / F.col("Open") * 100)
          .withColumn("Rango", (F.col("High") - F.col("Low")) / F.col("Open") * 100)
          .dropna(subset=["Retorno", "Rango"]))
vars13 = ["Retorno", "Rango"]
assembler13 = VectorAssembler(inputCols=vars13, outputCol="features")
scaler13 = StandardScaler(inputCol="features", outputCol="scaled", withMean=True, withStd=True)
km13 = Pipeline(stages=[assembler13, scaler13,
                        KMeans(featuresCol="scaled", k=2, seed=SEED)]).fit(df13)
gmm13 = Pipeline(stages=[assembler13, scaler13,
                         GaussianMixture(featuresCol="scaled", k=2, seed=SEED)]).fit(df13)
pred_km = km13.transform(df13)
pred_gmm = gmm13.transform(df13)
evaluador = ClusteringEvaluator(featuresCol="scaled", predictionCol="prediction", metricName="silhouette")
print("Silhouette KMeans:", round(evaluador.evaluate(pred_km), 4))
print("Silhouette GMM   :", round(evaluador.evaluate(pred_gmm), 4))
print("Tamaño y medias por cluster - KMeans")
pred_km.groupBy("prediction").agg(F.count("*").alias("n"), *[F.avg(c).alias(c) for c in vars13]) \
       .orderBy("prediction").show()
print("Tamaño y medias por cluster - GMM")
pred_gmm.groupBy("prediction").agg(F.count("*").alias("n"), *[F.avg(c).alias(c) for c in vars13]) \
        .orderBy("prediction").show()
print("Pesos de las gaussianas:", [round(w, 3) for w in gmm13.stages[-1].weights])
# ¿Coinciden las asignaciones? Aplicamos el GMM sobre la salida de KMeans y cruzamos fila a fila
ambos = gmm13.transform(pred_km.withColumnRenamed("prediction", "kmeans").drop("features", "scaled"))
ambos.crosstab("kmeans", "prediction").show()   # filas = cluster KMeans, columnas = cluster GMM
print("Comparación: KMeans asigna cada punto al centro más cercano (clusters esféricos). Aquí separa los días\n"
      "de caída fuerte (Retorno medio de -2 %) del resto. GMM da una probabilidad de pertenencia (columna\n"
      "probability) y admite clusters elípticos de distinto tamaño: separa los días 'normales' (83 % de peso)\n"
      "de los de rango alto, suban o bajen. Ambos encuentran un grupo grande y uno pequeño, pero no son los\n"
      "mismos días (ver la tabla cruzada). La silhouette dice cuál separa mejor los grupos (mayor = mejor).")

# ============================================================================ Ej14
# Pipeline de Spark que encadene un VectorAssembler y un KMeans.
print("Ej14")
df14 = df.filter(F.col("Ticker") == "BBVA.MC").select("Fecha", "Open", "Close").dropna()


def crear_pipeline(k: int) -> Pipeline:
    """VectorAssembler -> KMeans. (Con StandardScaler en medio sería lo ideal si las escalas difieren.)"""
    assembler = VectorAssembler(inputCols=["Open", "Close"], outputCol="features")
    kmeans = KMeans(featuresCol="features", k=k, seed=SEED)   # seed del modelo: fija los centroides iniciales
    return Pipeline(stages=[assembler, kmeans])


modelo14 = crear_pipeline(3).fit(df14)          # fit -> PipelineModel
pred14 = modelo14.transform(df14)               # añade features y prediction
pred14.groupBy("prediction").count().orderBy("prediction").show()
print("Centros:", [c.round(2).tolist() for c in modelo14.stages[-1].clusterCenters()])

# ============================================================================ Ej15
# Hyperopt para encontrar el mejor k del pipeline anterior, registrando cada intento en MLflow.
print("Ej15")
shutil.rmtree(MLRUNS, ignore_errors=True)       # solo para practicar: si no, las runs se acumulan entre ejecuciones
mlflow.set_tracking_uri(MLRUNS.as_uri())        # file:///C:/.../mlruns
EXPERIMENTO = "kmeans_BBVA_preguntas"
mlflow.set_experiment(EXPERIMENTO)
evaluador14 = ClusteringEvaluator(featuresCol="features", metricName="silhouette")


def objetivo(params):
    k = int(params["k"])                         # quniform devuelve float (3.0)
    with mlflow.start_run():
        modelo = crear_pipeline(k).fit(df14)
        sil = evaluador14.evaluate(modelo.transform(df14))
        mlflow.log_param("k", k)
        mlflow.log_param("seed", SEED)
        mlflow.log_metric("silhouette", sil)
        # mlflow.spark.log_model(modelo, "modelo")   # opcional: guarda el modelo (tarda bastante en Windows)
    return {"loss": -sil, "status": STATUS_OK}   # Hyperopt MINIMIZA -> negativo de la silhouette


espacio = {"k": hp.quniform("k", 2, 8, 1)}       # k = 2..8 (7 valores posibles)
mejor = fmin(fn=objetivo, space=espacio, algo=tpe.suggest, max_evals=10, trials=Trials(),
             rstate=np.random.default_rng(SEED),  # seed de Hyperopt: fija qué valores de k propone
             show_progressbar=False)
print("Mejor k según Hyperopt:", int(mejor["k"]))

# ============================================================================ Ej16
# Recupera todas las runs del experimento, ordénalas por la métrica y muestra
# run_id, parámetros y métrica.
print("Ej16")
experimento = mlflow.get_experiment_by_name(EXPERIMENTO)
runs = mlflow.search_runs(experiment_ids=[experimento.experiment_id])
runs = runs.sort_values(by="metrics.silhouette", ascending=False)   # silhouette: mayor es mejor
for _, run in runs.iterrows():
    print(f"run_id={run['run_id']}  k={run['params.k']}  seed={run['params.seed']}  "
          f"silhouette={run['metrics.silhouette']:.4f}")

spark.stop()
