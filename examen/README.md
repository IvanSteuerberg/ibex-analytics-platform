# Preparación del examen práctico — MDAT

Material para preparar el examen práctico (≈ 2 h). La teoría no entra; solo la práctica.

## Estructura del examen

| Parte | Contenido | Peso orientativo | Tiempo orientativo |
|---|---|---|---|
| A | Arquitectura **MVC en PySpark** + Delta Lake: bronze → silver → gold en estrella, export Parquet | ~50 % | 55-60 min |
| B | **Power BI** sobre la capa gold: importar, modelo estrella, visuales, DAX, justificación | ~25 % | 30-35 min |
| C | **ML no supervisado**: KMeans o GaussianMixture con Pipeline + Hyperopt + MLflow | ~25 % | 30-35 min |

Entorno: VS Code con la extensión *Spark & Hive Tools* y una chuleta con los nombres de las funciones.
No hace falta memorizar nombres de funciones: lo que puntúa es **estructurar bien** (MVC), **encadenar** los pasos
en el orden correcto y **justificar** los resultados.

## Contenido

| Fichero | Qué es |
|---|---|
| [01_mvc_spark_delta.md](01_mvc_spark_delta.md) | Guía: esqueleto MVC, SparkSession, lectura/escritura, limpieza, Delta, gold en estrella |
| [01_ejercicios_mvc_spark_delta.md](01_ejercicios_mvc_spark_delta.md) | Ejercicios graduados con soluciones plegables |
| [02_powerbi_gold.md](02_powerbi_gold.md) | Guía: Power Query, modelo, visuales, recetario DAX |
| [02_ejercicios_powerbi.md](02_ejercicios_powerbi.md) | Ejercicios graduados con soluciones plegables |
| [03_ml_kmeans_gmm.md](03_ml_kmeans_gmm.md) | Guía: Pipeline, KMeans, GaussianMixture, seeds, Hyperopt, MLflow, feature store |
| [03_ejercicios_ml.md](03_ejercicios_ml.md) | Ejercicios graduados con soluciones plegables |
| [examenes/](examenes/) | 3 exámenes simulados (fácil, medio, difícil) + datos + soluciones MVC ejecutables |
| `fuentes/` | Texto extraído de los enunciados de las prácticas (referencia) |

## Plan de estudio sugerido

1. **Día 1**: lee `01_mvc_spark_delta.md` y monta el esqueleto MVC de memoria hasta que tardes menos de 10 minutos.
   Haz los ejercicios ★ y ★★ del bloque 1.
2. **Día 2**: `03_ml_kmeans_gmm.md` + ejercicios ★/★★. Practica la receta Pipeline → Hyperopt → MLflow sin mirar.
3. **Día 3**: `02_powerbi_gold.md` + ejercicios (en Windows con Power BI Desktop). Prepara frases de justificación.
4. **Día 4**: Examen 1 (fácil) cronometrado → corrige con `examenes/soluciones/examen_1/`.
5. **Día 5**: Examen 2 (medio) cronometrado → corrige. Repasa los ★★★ en los que falles.
6. **Día 6**: Examen 3 (difícil) cronometrado → corrige.

## Ejecutar las soluciones de los exámenes

```bash
cd preparacion_examen/examenes/soluciones/examen_1 && python main.py
```

(Con el entorno `aplicacion2026` activado.)
