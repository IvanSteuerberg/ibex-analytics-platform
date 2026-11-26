import src.config.ml_config  # noqa: F401 - silencia ruido y fija variables de entorno antes de importar mlflow
from src.config.spark_session import get_spark_session
from src.controllers.ml_controller import MLController
from src.controllers.practice_controller import PracticeController


def main():
    spark = get_spark_session()
    controller = PracticeController(spark)

    # ===== CLASE 1 =====
    # Bronze en Parquet. Ojo: Ej1b, Ej2b y Ej2c escriben Parquet; si bronze ya es Delta (Ej3),
    # borra data/lake/bronze antes de volver a ejecutarlos.

    # Ej1-a
    # print("Ej1-a")
    # controller.ejecutar_ej1a()

    # Ej1-b
    # print("Ej1-b")
    # controller.ejecutar_ej1b()

    # Ej1-c
    # print("Ej1-c")
    # controller.ejecutar_ej1c()

    # Ej2-a
    # print("Ej2-a")
    # controller.ejecutar_ej2a()

    # Ej2-b
    # print("Ej2-b")
    # controller.ejecutar_ej2b()

    # Ej2-c
    # print("Ej2-c")
    # controller.ejecutar_ej2c()

    # ===== CLASE 2 =====
    # Delta sobre bronze/ibex. Ej5c, Ej5d y Ej6 modifican la tabla en cada ejecución.

    # Ej3
    # print("Ej3")
    # controller.ejecutar_ej3()

    # Ej4
    # print("Ej4")
    # controller.ejecutar_ej4()

    # Ej5-a
    # print("Ej5-a")
    # controller.ejecutar_ej5a()

    # Ej5-b
    # print("Ej5-b")
    # controller.ejecutar_ej5b()

    # Ej5-c
    # print("Ej5-c")
    # controller.ejecutar_ej5c()

    # Ej5-d
    # print("Ej5-d")
    # controller.ejecutar_ej5d()

    # Ej6
    # print("Ej6")
    # controller.ejecutar_ej6()

    # ===== CLASE 3 =====

    # Ej7
    # print("Ej7")
    # controller.ejecutar_ej7()

    # Ej8
    # print("Ej8")
    # controller.ejecutar_ej8()

    # Ej9
    # print("Ej9")
    # controller.ejecutar_ej9()

    # Ej10
    # print("Ej10")
    # controller.ejecutar_ej10()

    # Ej11
    # print("Ej11")
    # controller.ejecutar_ej11()

    # Ej12
    # print("Ej12")
    # controller.ejecutar_ej12()

    # Ej13
    # print("Ej13")
    # controller.ejecutar_ej13()

    # ===== PRÁCTICA 3 =====
    # Instanciamos el controlador encargado de la Práctica 3 (MLOps + Clustering no supervisado)
    ml_controller = MLController(spark)

    # --- CLASE 1: Sistema MLOps (Pipeline, Hyperopt, MLflow y Feature Store) ---

    # Ej1
    print("Ej1")
    # Entrena KMeans (k=2..6) sobre BBVA.MC (Open, Close) evaluando Silhouette y registra en MLflow
    ml_controller.ejecutar_ej1()

    # Ej2
    print("Ej2")
    # Optimiza k automáticamente con Hyperopt (Davies-Bouldin) registrando cada intento en MLflow
    ml_controller.ejecutar_ej2()

    # Ej3
    print("Ej3")
    # Recupera de MLflow todas las runs del experimento de Ej2 ordenadas por Davies-Bouldin
    ml_controller.ejecutar_ej3()

    # Ej4
    print("Ej4")
    # Versiona las features en Delta (Feature Store), reentrena el mejor k y verifica determinismo
    ml_controller.ejecutar_ej4()

    # Ej5
    print("Ej5")
    # Repite la búsqueda en otra empresa (SAN.MC) en un experimento distinto y compara en MLflow
    ml_controller.ejecutar_ej5()

    # --- CLASE 2: Correlaciones y Aprendizaje no supervisado (KMeans y GMM) ---

    # Ej6
    print("Ej6")
    # Calcula Return, RangeLow, RangeOpen y muestra la matriz de correlación de Pearson sobre gold
    ml_controller.ejecutar_ej6()

    # Ej7
    print("Ej7")
    # Calcula la correlación de Pearson diaria entre Sentimiento y Return sin agrupar
    ml_controller.ejecutar_ej7()

    # Ej8
    print("Ej8")
    # Agrupa por Sector y mes y evalúa correlación contemporánea y predictiva (mes siguiente)
    ml_controller.ejecutar_ej8()

    # Ej9
    print("Ej9")
    # Agrupa toda la tabla gold (días tranquilos vs volátiles) con KMeans y GaussianMixture en MLflow
    ml_controller.ejecutar_ej9()

    # Finalizar la sesión de Spark
    spark.stop()


if __name__ == "__main__":
    main()
