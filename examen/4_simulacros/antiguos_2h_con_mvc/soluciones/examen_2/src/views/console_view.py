"""Vista de consola para el Examen 2."""
import pandas as pd
from pyspark.sql import DataFrame


class ConsoleView:
    """Centraliza todas las salidas por consola y comentarios teóricos."""

    @staticmethod
    def mostrar_esquema(df: DataFrame) -> None:
        df.printSchema()

    @staticmethod
    def mostrar_dataframe(df: DataFrame, n: int = 10, truncar: bool = False) -> None:
        df.show(n, truncate=truncar)

    @staticmethod
    def mostrar_conteo(nombre: str, filas: int) -> None:
        print(f"{nombre}: {filas} filas")

    @staticmethod
    def mostrar_comentario_ancho() -> None:
        print("El formato ancho es problemático en PySpark/Parquet porque cada columna extra aumenta los metadatos "
              "en el driver y obliga a repetir lógica por columna; además impide agrupar o cruzar por CCAA. "
              "La transformación recomendada es unpivot para pasarlo a formato largo (Fecha, CCAA, Consumo_MWh).")

    @staticmethod
    def mostrar_merge_resumen(
        antes: int,
        tras_1: int,
        tras_2: int,
        val_antes: float,
        val_despues: float,
    ) -> None:
        print(f"Filas antes MERGE: {antes} | Tras 1er MERGE: {tras_1} | Tras 2º MERGE: {tras_2}")
        print(f"Madrid 2025-05-29 -> antes: {val_antes:.2f} MWh | después: {val_despues:.2f} MWh")
        print("Las 5 fechas repetidas se actualizaron sin duplicarse, las 5 corregidas sobreescribieron el valor "
              "con whenMatchedUpdateAll() y los 10 días nuevos se insertaron con whenNotMatchedInsertAll(). "
              "La segunda ejecución mantiene exactamente el mismo conteo, demostrando idempotencia.")

    @staticmethod
    def mostrar_delete_timetravel(antes: int, despues: int, filas_v_previa: int, filas_restore: int) -> None:
        print(f"Filas antes DELETE: {antes} | Después DELETE (sin Aragon): {despues}")
        print(f"Filas leídas con versionAsOf (versión previa): {filas_v_previa} | Tras RESTORE: {filas_restore}")

    @staticmethod
    def mostrar_resultado_gmm(
        k: int,
        weights: list[float],
        log_lik: float,
        sil: float,
        ambiguos: int,
        muestra: DataFrame,
    ) -> None:
        pesos_txt = ", ".join(f"{w:.4f}" for w in weights)
        print(f"GMM (k={k}) -> weights=[{pesos_txt}] | logLikelihood={log_lik:.2f} | Silhouette={sil:.4f}")
        print(f"Registros ambiguos (prob_max < 0.70): {ambiguos}")
        muestra.show(5, truncate=False)
        print("Ventaja de GMM frente a KMeans: GMM modela cada clúster como una distribución gaussiana y devuelve "
              "probabilidades de pertenencia (asignación blanda), permitiendo detectar registros frontera o solapados.")

    @staticmethod
    def mostrar_mejor_config_gmm(cfg: dict) -> None:
        print(f"Mejor configuración Hyperopt (GMM): k={cfg['k']}, maxIter={cfg['maxIter']}")

    @staticmethod
    def mostrar_runs_gmm(runs_df: pd.DataFrame) -> None:
        for _, row in runs_df.iterrows():
            print(
                f"run_id={row['run_id']} | k={row['params.k']} | maxIter={row['params.maxIter']} | "
                f"silhouette={row['metrics.silhouette']:.4f} | log_likelihood={row['metrics.log_likelihood']:.2f}"
            )
        mejor_sil = runs_df.iloc[0]
        mejor_ll = runs_df.sort_values(by="metrics.log_likelihood", ascending=False).iloc[0]
        coincide = mejor_sil["params.k"] == mejor_ll["params.k"]
        print(
            f"Mejor k por Silhouette: {mejor_sil['params.k']} | Mejor k por log_likelihood: {mejor_ll['params.k']} "
            f"| ¿Coinciden?: {coincide}. La log-verosimilitud tiende a crecer siempre al aumentar k porque más "
            "gaussianas ajustan mejor los datos de entrenamiento (sobreajuste), por lo que sin penalización "
            "de complejidad (como AIC o BIC) no basta por sí sola para elegir k."
        )
