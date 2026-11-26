# IBEX-35 Data System

**Autores:** Iván Rodríguez Steuerberg y Álvaro Rodríguez Pino

Este repositorio contiene un sistema de datos completo sobre el dominio de la bolsa española. La aplicación se construye progresivamente para procesar y analizar la volatilidad y evolución del índice IBEX 35, con el fin de identificar tendencias bursátiles.

## Estructura del Data Lake
El proyecto implementa un pipeline de datos bajo la arquitectura Medallion (capas Bronze, Silver y Gold) utilizando el formato Delta Lake. El flujo de datos limpia, integra y cruza dos fuentes principales:
*   Precios diarios de cotización extraídos de Yahoo Finance (`yfinance`).
*   Índice de sentimiento de mercado estructurado por sector (archivo CSV).

## Stack Tecnológico
*   **Entorno:** Python 3.11.
*   **Procesamiento:** Apache Spark 4.x (PySpark en modo local).
*   **Almacenamiento:** Delta Lake.
*   **Características:** Soporte para transacciones ACID, control de versiones (Time Travel) y operaciones como MERGE y DELETE.

## Power BI (Práctica 2)
El informe está en `powerbi/ibex_p2.pbix` y lleva los datos importados, así que se abre sin ejecutar nada. Lee la gold exportada en `data/export/gold` (Ej13 de la Práctica 1). Para actualizar los datos en otro ordenador: *Inicio → Transformar datos → Editar parámetros* y poner en `RutaGold` la ruta completa a `data/export/gold`; después, *Actualizar*.

## Machine Learning (Práctica 3)
Capa de clustering no supervisado (`KMeans` y `GaussianMixture`), análisis de correlaciones y MLOps sobre la tabla `hecho_cotizacion` de la capa gold: pipeline en Spark MLlib (`VectorAssembler` → `StandardScaler` → `KMeans` / `GaussianMixture`), búsqueda de hiperparámetros con Hyperopt, seguimiento de ejecuciones con MLflow y feature store versionado en Delta Lake.

*   **Clase 1 (Ej1–Ej5):** clustering por niveles de precio sobre `BBVA.MC` y `SAN.MC` (`KMeans`), búsqueda de `k` con Hyperopt y Davies-Bouldin, feature store v1 y comparativa en MLflow (`kmeans_BBVA_ej1`, `kmeans_BBVA`, `kmeans_SAN`).
*   **Clase 2 (Ej6–Ej9):** matriz de correlación de Pearson con `VectorAssembler` y `Correlation`, correlación diaria y agregada sector-mes entre `Sentimiento` y `Return`, y clustering de días tranquilos frente a volátiles (`Return`, `RangeOpen`, `LogVolumeRel`) comparando `KMeans` y `GaussianMixture` en los experimentos `kmeans_mercado` y `gmm_mercado`.
*   **Dependencias adicionales:** `mlflow`, `hyperopt` y `scikit-learn` (recogidas en `aplicacion2026.yaml`).
*   **Cómo ejecutar:** `python main.py` desde la raíz del proyecto (ejecuta los bloques Ej1–Ej9 de `PRÁCTICA 3`).
*   **Salidas:** los experimentos y runs se guardan en `mlruns/` y las features versionadas en `data/lake/features/` (ambas rutas calculadas desde la raíz del proyecto).
*   **Interfaz web de MLflow:**
    ```bash
    mlflow ui --backend-store-uri mlruns
    ```
