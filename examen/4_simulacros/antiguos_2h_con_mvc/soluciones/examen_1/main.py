"""Punto de entrada del Examen Simulado 1 (Nivel Fácil)."""
from src.config.spark_session import get_spark_session
from src.controllers.exam_controller import ExamController


def main():
    spark = get_spark_session(app_name="Examen1_IBEX")
    controller = ExamController(spark)

    # ===== PARTE A: MVC PySpark + Delta Lake =====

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

    # ===== PARTE C: ML no supervisado (KMeans + Hyperopt + MLflow) =====

    # Ej3-a
    print("Ej3-a")
    controller.ejecutar_ej3a()

    # Ej3-b
    print("Ej3-b")
    mejor_k = controller.ejecutar_ej3b()

    # Ej3-c
    print("Ej3-c")
    controller.ejecutar_ej3c()

    # Ej3-d
    print("Ej3-d")
    controller.ejecutar_ej3d(mejor_k)

    spark.stop()


if __name__ == "__main__":
    main()
