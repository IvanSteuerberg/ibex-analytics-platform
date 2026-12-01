"""Punto de entrada del Examen Simulado 3 (Nivel Difícil)."""
from src.config.spark_session import get_spark_session
from src.controllers.exam_controller import ExamController


def main():
    spark = get_spark_session(app_name="Examen3_SensoresIoT")
    controller = ExamController(spark)

    # ===== PARTE A: MVC PySpark + Delta Lake avanzado =====

    # Ej1-a
    print("Ej1-a")
    controller.ejecutar_ej1a()

    # Ej1-b
    print("Ej1-b")
    controller.ejecutar_ej1b()

    # Ej1-c
    print("Ej1-c")
    controller.ejecutar_ej1c()

    # Ej1-d
    print("Ej1-d")
    controller.ejecutar_ej1d()

    # Ej1-e
    print("Ej1-e")
    controller.ejecutar_ej1e()

    # Ej1-f
    print("Ej1-f")
    controller.ejecutar_ej1f()

    # ===== PARTE C: Feature Store + Hyperopt (KMeans vs GMM) + MLflow + Export Power BI =====

    # Ej3-a
    print("Ej3-a")
    controller.ejecutar_ej3a()

    # Ej3-b
    print("Ej3-b")
    controller.ejecutar_ej3b()

    # Ej3-c
    print("Ej3-c")
    mejor_global = controller.ejecutar_ej3c()

    # Ej3-d
    print("Ej3-d")
    controller.ejecutar_ej3d(mejor_global)

    spark.stop()


if __name__ == "__main__":
    main()
