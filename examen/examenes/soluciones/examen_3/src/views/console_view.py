"""Vista de consola para el Examen 3."""
import pandas as pd
from pyspark.sql import DataFrame


class ConsoleView:
    """Imprime resultados y justificaciones de la Parte A y la Parte C."""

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
    def mostrar_error(exc: Exception) -> None:
        print("Error capturado (schema enforcement):", str(exc).split("\n")[0])

    @staticmethod
    def mostrar_comentario_merge_schema() -> None:
        print("Para las filas antiguas de Q1, la columna nueva temperatura_c queda como null. "
              "Delta aplica schema enforcement por defecto para proteger la tabla frente a escrituras "
              "accidentales con columnas erróneas o cambios de tipo no deseados.")

    @staticmethod
    def mostrar_comentario_huerfanos() -> None:
        print("Registrar un miembro 'Desconocido' (Z00 / No registrado) en la dimensión conserva el 100 % "
              "de las lecturas válidas de sensores sin perder métricas ni romper la integridad referencial "
              "en Power BI, a la vez que hace visible el problema de catálogo para corregirlo.")

    @staticmethod
    def mostrar_verificacion_dim_fecha(filas: int, dias_esperados: int) -> None:
        print(f"dim_fecha: {filas} filas | Días naturales esperados: {dias_esperados} | Sin huecos: {filas == dias_esperados}")

    @staticmethod
    def mostrar_comentario_temperatura_nula() -> None:
        print("En Power BI, AVERAGE ignora los nulos (no sesga la media de abril, pero muestra en blanco Q1), "
              "mientras que en Spark MLlib VectorAssembler falla por defecto ante nulos (handleInvalid='error'). "
              "Estrategias: (1) excluir temperatura_c en el modelo global o crear una versión de features solo "
              "para Q2; (2) imputar con Imputer (mediana por mes/zona) o usar handleInvalid='skip' si solo "
              "interesa entrenar con los registros completos.")

    @staticmethod
    def mostrar_mejor_hyperopt(resumen: dict) -> None:
        print(
            f"[{resumen['experimento']}] Mejor Hyperopt -> algoritmo={resumen['algoritmo']}, "
            f"k={resumen['k']}, maxIter={resumen['maxIter']}"
        )

    @staticmethod
    def mostrar_comparativa_experimentos(resultados: dict[str, pd.DataFrame]) -> dict:
        mejores = []
        for nombre_exp, df_runs in sorted(resultados.items()):
            print(f"--- Experimento: {nombre_exp} ({len(df_runs)} runs) ---")
            for _, row in df_runs.iterrows():
                print(
                    f"  run_id={row['run_id']} | algo={row['params.algoritmo']} | "
                    f"k={row['params.k']} | maxIter={row['params.maxIter']} | "
                    f"silhouette={row['metrics.silhouette']:.4f}"
                )
            top = df_runs.iloc[0]
            mejores.append({
                "experimento": nombre_exp,
                "run_id": top["run_id"],
                "algoritmo": top["params.algoritmo"],
                "k": int(top["params.k"]),
                "maxIter": int(top["params.maxIter"]),
                "feature_version": int(top["params.feature_version"]),
                "silhouette": float(top["metrics.silhouette"]),
            })

        print("=== Mejor run por experimento ===")
        for m in mejores:
            print(
                f"{m['experimento']}: algo={m['algoritmo']}, k={m['k']}, "
                f"maxIter={m['maxIter']}, silhouette={m['silhouette']:.4f} (run_id={m['run_id']})"
            )

        ganador = max(mejores, key=lambda x: x["silhouette"])
        print(
            f"Ganador global: {ganador['experimento']} (feature_version={ganador['feature_version']}, "
            f"algoritmo={ganador['algoritmo']}, k={ganador['k']}, silhouette={ganador['silhouette']:.4f}). "
            "Comparar experimentos separados por versión de features permite evaluar objetivamente si añadir "
            "variables extra (ruido_db y pm25_media_movil_7d) mejora o diluye la separación entre clústeres."
        )
        return ganador
