"""Simulacro v2 - ejercicios. Ejecutar desde la raíz del repo:

    python examen/4_simulacros/v2_innovacion/generar_datos.py      (solo la primera vez: "descarga" los datos)
    python examen/4_simulacros/v2_innovacion/solucion/main.py
"""
import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.sql import functions as F

import modelo as m   # primero modelo: fija las variables de entorno de MLflow antes de importarlo
import mlflow
from config import (CSV_REVISION, DELTA_INNOVACION, JSON_2025, JSON_EMPRESAS, MLRUNS, MODELO_CLUSTERING,
                    get_spark)

EXPERIMENTO = "examen_v2_clustering_innovacion"


def main():
    spark = get_spark()
    mlflow.set_tracking_uri(MLRUNS.as_uri())

    # Ej1
    print("Ej1")
    df_raw = m.cargar_json(spark, JSON_EMPRESAS)
    df_raw.printSchema()
    df_raw.show(5, truncate=False)
    print(f"Filas cargadas: {df_raw.count()}")
    m.exportar_csv_para_revisar(df_raw, CSV_REVISION)   # para abrirlo en Excel y "ver" los datos

    # Ej2
    print("Ej2")
    df = m.limpiar(df_raw).cache()
    print(f"Duplicados eliminados: {df_raw.count() - df.count()} | Filas: {df.count()}")
    print(f"Sectores distintos: {df_raw.select('sector').distinct().count()} -> {df.select('sector').distinct().count()}")
    df.groupBy("sector").count().orderBy("sector").show()
    m.contar_nulos(df).show()

    # Ej3
    print("Ej3")
    df_calc = m.anadir_inversion_calculando(df)
    (m.caso_regla(df_calc)
        .select("empresa_id", "anio", "inversion_innovacion", "inversion_innovacion_calculando", "caso")
        .orderBy("caso", "empresa_id").dropDuplicates(["caso"]).show())
    m.caso_regla(df_calc).groupBy("caso").count().orderBy("caso").show()

    # Ej4
    print("Ej4")
    datos_2024 = df.filter(F.col("anio") == 2024)
    con_derivadas = m.derivadas().transform(datos_2024)
    matriz = m.matriz_correlacion(con_derivadas, m.CANDIDATAS)
    np.set_printoptions(precision=2, suppress=True, linewidth=140)
    print(m.CANDIDATAS)
    print(matriz)
    print(f"Pares redundantes (|r| >= 0,85): {m.pares_redundantes(matriz, m.CANDIDATAS)}")
    print(f"Features elegidas: {m.FEATURES}")

    # Ej5
    print("Ej5")
    preparado = Pipeline(stages=m.etapas_preparacion()).fit(datos_2024).transform(datos_2024).cache()
    mejor = m.optimizar(preparado, EXPERIMENTO)
    print(f"Mejor configuración según Hyperopt: {mejor}")
    # seed=1 en KMeans/GaussianMixture fija la inicialización; rstate fija qué combinaciones prueba Hyperopt
    runs = mlflow.search_runs(experiment_names=[EXPERIMENTO]).sort_values("metrics.silhouette", ascending=False)
    columnas = ["params.algoritmo", "params.k", "metrics.silhouette", "metrics.training_cost",
                "metrics.log_likelihood"]
    print(runs[columnas].drop_duplicates().head(8).to_string(index=False))

    # Ej6
    print("Ej6")
    tuberia = m.tuberia_completa(mejor["algoritmo"], mejor["k"])
    print("Etapas: " + " -> ".join(type(e).__name__ for e in tuberia.getStages()))
    with mlflow.start_run(run_name="tuberia_final"):
        modelo = tuberia.fit(datos_2024)
        pred = modelo.transform(datos_2024)
        s = m.silhouette(pred)
        mlflow.log_params({**mejor, "etapas": " -> ".join(type(e).__name__ for e in tuberia.getStages())})
        mlflow.log_metric("silhouette", s)
    print(f"Silhouette de la tubería: {s:.4f}")
    m.perfil_clusters(pred).show()
    pred.crosstab("sector", "prediction").orderBy("sector_prediction").show()
    modelo.write().overwrite().save(MODELO_CLUSTERING)
    recargado = PipelineModel.load(MODELO_CLUSTERING)
    distintas = recargado.transform(datos_2024).select("empresa_id", "prediction") \
        .exceptAll(pred.select("empresa_id", "prediction")).count()
    print(f"Modelo guardado y recargado: ¿mismas predicciones? {distintas == 0}")

    # Ej7 (opcional)
    print("Ej7")
    m.escribir_delta(df, DELTA_INNOVACION)
    antes = m.leer_delta(spark, DELTA_INNOVACION).count()
    nuevos = m.limpiar(m.cargar_json(spark, JSON_2025))     # misma limpieza que los datos originales
    m.merge_upsert(spark, nuevos, DELTA_INNOVACION)
    print(f"Filas antes: {antes} | después: {m.leer_delta(spark, DELTA_INNOVACION).count()}")
    m.historial(spark, DELTA_INNOVACION).show()
    datos_2025 = m.leer_delta(spark, DELTA_INNOVACION).filter(F.col("anio") == 2025)
    print("Empresas de 2025 por cluster (modelo recargado, sin reentrenar):")
    recargado.transform(datos_2025).groupBy("prediction").count().orderBy("prediction").show()

    # Ej8 (opcional)
    print("Ej8")
    try:
        res = m.dbscan_sklearn(preparado, eps=0.5, min_samples=5)
        print(res.groupby("cluster").size().to_string())
        print(f"Empresas marcadas como ruido (-1): {(res['cluster'] == -1).sum()}")
    except ImportError:
        print("Falta scikit-learn: pip install scikit-learn")

    spark.stop()


if __name__ == "__main__":
    main()
