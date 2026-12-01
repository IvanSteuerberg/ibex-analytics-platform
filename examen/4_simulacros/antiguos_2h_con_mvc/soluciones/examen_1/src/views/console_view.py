"""Vista de consola: toda la salida por pantalla se centraliza aquí."""
import pandas as pd
from pyspark.sql import DataFrame


class ConsoleView:
    """Imprime DataFrames, métricas y comentarios de cada ejercicio."""

    @staticmethod
    def mostrar_esquema(df: DataFrame) -> None:
        df.printSchema()

    @staticmethod
    def mostrar_dataframe(df: DataFrame, n: int = 5, truncar: bool = False) -> None:
        df.show(n, truncate=truncar)

    @staticmethod
    def mostrar_conteo(nombre: str, filas: int) -> None:
        print(f"{nombre}: {filas} filas")

    @staticmethod
    def mostrar_bronze_vs_silver(nombre: str, bronze: int, silver: int) -> None:
        print(f"{nombre} -> bronze: {bronze} filas | silver: {silver} filas")

    @staticmethod
    def mostrar_antes_despues(antes: int, despues: int) -> None:
        print(f"Filas antes: {antes} | Filas después: {despues}")

    @staticmethod
    def mostrar_comentario_ej1a() -> None:
        print("Nulabilidad precios: Date, Ticker, Sector, Open, High, Low y Close son no nulos porque definen "
              "la clave y el precio obligatorio de la sesión; Volume admite nulos por posibles sesiones sin negociación.")
        print("Sentimiento CSV: todas las columnas llegan como string porque CSV es texto plano sin metadatos de tipo.")

    @staticmethod
    def mostrar_comentario_ej1b() -> None:
        print("En cada carpeta ha aparecido _delta_log con el commit 00000000000000000000.json (operación CONVERT). "
              "Es muy rápido porque solo crea metadatos y registra los ficheros Parquet existentes sin reescribirlos.")

    @staticmethod
    def mostrar_comentario_ej1e() -> None:
        print("coalesce(1) concentra la tabla en un único fichero .parquet por carpeta, simplificando la carga "
              "con el conector Carpeta de Power BI. No sería recomendable en tablas muy grandes (decenas de GB) "
              "porque fuerza todo el tráfico a un único executor y puede provocar errores de memoria.")

    @staticmethod
    def mostrar_resultado_kmeans(k: int, silhouette: float, reparto: DataFrame) -> None:
        print(f"KMeans (k={k}) -> Silhouette = {silhouette:.4f}")
        reparto.orderBy("prediction").show(truncate=False)

    @staticmethod
    def mostrar_comentario_scaler() -> None:
        print("StandardScaler es imprescindible porque KMeans usa distancia euclidiana: sin escalar, Volume "
              "(en millones) dominaría por completo a Close (decenas) y Rango_Dia_Pct (unidades).")

    @staticmethod
    def mostrar_mejor_k(mejor_k: int) -> None:
        print(f"Mejor k seleccionado por Hyperopt: {mejor_k}")

    @staticmethod
    def mostrar_comentario_semillas() -> None:
        print("Semilla 1 (KMeans seed=42): fija la inicialización de los centroides para que un mismo k dé "
              "siempre el mismo clustering.")
        print("Semilla 2 (Hyperopt rstate=np.random.default_rng(42)): fija la secuencia de combinaciones "
              "que prueba el optimizador TPE.")

    @staticmethod
    def mostrar_runs_mlflow(runs_df: pd.DataFrame) -> None:
        for _, row in runs_df.iterrows():
            print(f"run_id={row['run_id']} | k={row['params.k']} | silhouette={row['metrics.silhouette']:.4f}")

    @staticmethod
    def mostrar_comprobacion_feature_store(sil_original: float, sil_reentrenado: float) -> None:
        iguales = abs(sil_original - sil_reentrenado) < 1e-9
        print(f"Silhouette original: {sil_original:.6f} | Reentrenado desde Feature Store v1: {sil_reentrenado:.6f} "
              f"| Idéntico: {iguales}")
        print("Versionar las features en un Feature Store junto con la seed fija garantiza que cualquier "
              "reentrenamiento futuro use exactamente los mismos datos preparados y reproduzca el modelo.")
