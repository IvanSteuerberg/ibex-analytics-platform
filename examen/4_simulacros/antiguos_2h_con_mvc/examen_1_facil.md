# Examen Simulado 1 (Nivel Fácil) — Análisis bursátil del IBEX reducido

- **Duración orientativa:** 2 horas (120 minutos)
- **Puntuación total:** 10,0 puntos (+ hasta 1,0 punto extra en apartados opcionales, tope 10,0)
- **Entorno permitido:** VS Code con *Spark & Hive Tools*, Power BI Desktop y la hoja resumen con los nombres de las funciones. Sin acceso a IA ni a internet.

---

## Tabla de puntuación y tiempos orientativos

| Parte | Contenido | Ejercicios | Puntuación | Tiempo orientativo |
|---|---|---|---|---|
| **Parte A** | MVC en PySpark + Delta Lake (bronze → silver → gold en estrella + export Parquet) | `Ej1-a` a `Ej1-e` (`Ej1-f` opc.) | **5,00 pts** (+0,50 opc.) | 55 min |
| **Parte B** | Power BI Desktop sobre la capa gold | `Ej2-a` a `Ej2-d` | **2,50 pts** | 30 min |
| **Parte C** | ML no supervisado: KMeans + Pipeline + Hyperopt + MLflow | `Ej3-a` a `Ej3-c` (`Ej3-d` opc.) | **2,50 pts** (+0,50 opc.) | 35 min |
| **TOTAL** | | | **10,00 pts** | **120 min** |

---

## Normativa obligatoria de entrega y código

> [!CAUTION]
> El incumplimiento de las normas básicas de entrega (rutas absolutas, código que no ejecuta o ausencia de etiquetas) penaliza gravemente o invalida la entrega.

1. **Arquitectura MVC:** La lógica debe ir en clases/funciones reutilizables dentro de `src/models/`; `src/controllers/` orquesta los ejercicios; `src/views/` se encarga exclusivamente de imprimir por consola; `main.py` lanza la ejecución en orden.
2. **Módulo aparte de Spark:** La `SparkSession` configurada para Delta Lake debe crearse en `src/config/spark_session.py`.
3. **Rutas relativas:** Prohibido usar rutas absolutas (`C:\...` o `/home/...`). Centraliza las rutas relativas en `src/config/paths.py`.
4. **Etiquetado estricto:** Cada ejercicio debe ir precedido por su comentario y su `print` exacto, por ejemplo:
   ```python
   # Ej1-a
   print("Ej1-a")
   ```
5. **Salidas limpias:** Imprime **únicamente** lo que pide cada apartado ("Muestra..."). Las respuestas a "Comenta..." o "Reflexiona..." deben imprimirse por consola desde la vista.
6. **Qué entregar:**
   - Carpeta completa del proyecto Python (`.py`) ejecutable con `python main.py` (sin carpetas temporales `data/lake`, `mlruns`, `__pycache__` si se pide ligero, o el proyecto autocontenido según indique el enunciado de clase).
   - Archivo `.pbix` de Power BI Desktop con el modelo y los visuales de la Parte B.
   - Documento breve (Markdown o PDF) con las capturas y justificaciones de la Parte B.

---

## Descripción de los datos de entrada

Los ficheros se encuentran en la carpeta `datos/examen1/` (referéncialos con rutas relativas desde tu proyecto):

| Fichero | Formato / Separador | Columnas / Campos | Notas y defectos conocidos |
|---|---|---|---|
| `precios_ibex_sintetico.csv` | CSV, separador `;`, cabecera | `Date`, `Ticker`, `Sector`, `Open`, `High`, `Low`, `Close`, `Volume` | 5 empresas del IBEX (`BBVA.MC`, `SAN.MC`, `IBE.MC`, `REP.MC`, `ITX.MC`), sesiones laborables de enero a septiembre de 2025. Contiene filas duplicadas exactas, algunos valores vacíos en `Close` (inválidos) y algunos valores vacíos en `Volume` (permitidos). |
| `sentimiento_ibex.csv` | CSV, separador `;`, cabecera | `Fecha`, `Sector`, `Sentimiento` | Índice de sentimiento diario por sector (2021–2026). Los nombres de `Sector` tienen espacios y mayúsculas/minúsculas inconsistentes (`"  ENERGY "`, `"financial services"`). Incluye sectores que no están en el IBEX (como `Crypto`). |
| `companies.json` | JSON (array de objetos) | `ticker`, `name` | Catálogo de nombres oficiales de las empresas del IBEX-35. |

---

## Parte A — Arquitectura MVC en PySpark y Delta Lake (5,00 puntos · ~55 min)

Construye el proyecto MVC con la estructura `main.py`, `src/config/{spark_session.py, paths.py}`, `src/models/`, `src/views/console_view.py` y `src/controllers/`.

- **Ej1-a (0,75 pts):** Crea funciones en el modelo para cargar en la capa **bronze** (en formato **Parquet**) las dos fuentes CSV:
  1. Lee `precios_ibex_sintetico.csv` aplicando un `StructType` explícito (definiendo correctamente si cada columna admite nulos o no) y guárdalo en `data/lake/bronze/precios`. Comenta la nulabilidad elegida para cada columna (en especial `Close` vs `Volume`).
  2. Lee `sentimiento_ibex.csv` sin inferir esquema (`header=True`, `sep=";"`) y guárdalo en `data/lake/bronze/sentimiento`. Observa y comenta por qué todas las columnas llegan como `string`.
  - **Muestra:** el esquema y el número de filas escritas de ambas tablas bronze.

- **Ej1-b (0,75 pts):** Convierte las dos carpetas Parquet de `bronze` (`precios` y `sentimiento`) en tablas **Delta Lake** sin reescribir los datos (`convertToDelta`).
  - **Muestra:** el `history()` (columnas `version`, `timestamp`, `operation`) de ambas tablas.
  - **Comenta:** qué ha aparecido dentro de cada carpeta (`_delta_log`) y por qué la conversión es rápida.

- **Ej1-c (1,25 pts):** Construye la capa **silver** en Delta Lake limpiando las fuentes en funciones reutilizables del modelo:
  1. **Sentimiento (`data/lake/silver/sentimiento`):** normaliza `Sector` (elimina espacios y unifica mayúsculas con `trim` + `initcap`), convierte `Fecha` a `date`, unifica `,` a `.` y convierte `Sentimiento` a `double`, elimina filas con nulos y elimina duplicados por `(Fecha, Sector)`.
  2. **Precios (`data/lake/silver/precios`):** elimina las filas con nulos en `Date`, `Ticker`, `Sector`, `Open`, `High`, `Low` o `Close` (**conservando** las filas donde solo `Volume` sea nulo) y elimina duplicados por `(Ticker, Date)`.
  3. **Empresas (`data/lake/silver/empresas`):** lee `companies.json`, renombra las columnas a `Ticker` y `Nombre`, y cruza con los pares únicos `(Ticker, Sector)` de `silver/precios` para quedarte solo con las 5 empresas del dataset con su nombre y sector.
  - **Muestra:** filas en bronze vs filas en silver para precios y sentimiento, y las 5 primeras filas de `silver/empresas`.

- **Ej1-d (1,50 pts):** Construye la capa **gold** siguiendo un **modelo en estrella** (tablas Delta independientes en `data/lake/gold/`):
  - `hecho_cotizacion`: cruza `silver/precios` con `silver/sentimiento` por `(Sector, Date = Fecha)` mediante `left join`. Añade dos columnas calculadas:
    - `Variacion_Intradia_Pct = (Close - Open) / Open * 100`
    - `Rango_Dia_Pct = (High - Low) / Open * 100`
  - `dim_empresa`: columnas `Ticker`, `Nombre`, `Sector` (sin duplicados).
  - `dim_fecha`: una fila por fecha distinta de `silver/precios` con `Date`, `Anio`, `Trimestre`, `Mes`, `Dia_Semana` y `Dia_Semana_Num` (1 = lunes … 5 = viernes).
  - **Muestra:** el esquema y las 5 primeras filas de `hecho_cotizacion`, y el conteo de filas de cada tabla de gold.

- **Ej1-e (0,75 pts):** Exporta todas las tablas de `gold` a formato **Parquet** en `data/export/gold/<nombre_tabla>` usando `coalesce(1)` para dejarlas listas para Power BI.
  - **Muestra:** el nombre de cada tabla exportada y su número de filas.
  - **Comenta:** por qué se utiliza `coalesce(1)` al exportar para Power BI y en qué escenario dejaría de ser recomendable.

- **Ej1-f (opcional, +0,50 pts):** Sobre `data/lake/bronze/precios`, guarda la versión actual, elimina con `DELETE` todas las filas de `REP.MC`, muestra las filas antes y después, comprueba con `versionAsOf` que los datos anteriores siguen accesibles, y finalmente restaura la tabla a la versión previa con `restoreToVersion`. Muestra el `history()` final y el conteo restaurado.

---

## Parte B — Visualización y análisis con Power BI Desktop (2,50 puntos · ~30 min)

Trabaja exclusivamente sobre las carpetas Parquet exportadas en `data/export/gold/`.

- **Ej2-a (0,50 pts) — Importación y modelo en estrella:**
  1. Conecta Power BI a `hecho_cotizacion`, `dim_empresa` y `dim_fecha` usando el conector **Carpeta** → *Transformar datos*.
  2. Filtra por `Extension = ".parquet"`, combina los archivos, elimina `Source.Name`, verifica los tipos de datos (`Date` como fecha, precios y porcentajes como número decimal, `Volume` como entero) y renombra cada consulta.
  3. En la vista **Modelo**, crea/verifica las relaciones del modelo en estrella (`dim_empresa[Ticker]` → `hecho_cotizacion[Ticker]` y `dim_fecha[Date]` → `hecho_cotizacion[Date]`), indicando cardinalidad y dirección del filtro cruzado.

- **Ej2-b (0,75 pts) — DAX básico, tarjetas KPI y segmentador:**
  1. Crea las siguientes **medidas DAX** sobre `hecho_cotizacion`:
     - `Empresas` (recuento distinto de tickers).
     - `Sesiones` (recuento distinto de fechas).
     - `Variación Intradía Media %` (promedio de `Variacion_Intradia_Pct`).
     - `Sentimiento Medio` (promedio de `Sentimiento`).
  2. Crea una **columna calculada** `Tipo_Sesion` en `hecho_cotizacion` que clasifique cada fila en `"Alcista"` (`Variacion_Intradia_Pct > 0.2`), `"Bajista"` (`Variacion_Intradia_Pct < -0.2`) o `"Plana"` en caso contrario.
  3. Añade al lienzo 3 tarjetas KPI (`Empresas`, `Variación Intradía Media %`, `Sentimiento Medio`) y un **segmentador** (slicer) por `dim_empresa[Ticker]`.

- **Ej2-c (0,75 pts) — Visualizaciones principales:**
  1. **Gráfico de líneas:** evolución de `Close` (agregado como **Promedio**) por `dim_fecha[Date]`.
  2. **Gráfico de barras agrupadas:** `Variación Intradía Media %` por `dim_empresa[Sector]`.
  3. **Diagrama de dispersión:** relación entre `Sentimiento` (eje X) y `Variacion_Intradia_Pct` (eje Y), con leyenda `dim_empresa[Ticker]`.

- **Ej2-d (0,50 pts) — Justificación y análisis:**
  - Justifica en 2–3 líneas por qué has elegido cada tipo de gráfico y explica la diferencia entre la columna calculada `Tipo_Sesion` y las medidas DAX creadas.
  - Filtra por `BBVA.MC` en el segmentador y comenta qué observas en la evolución del precio y en la dispersión frente al sentimiento.

---

## Parte C — Aprendizaje no supervisado con Spark MLlib, Hyperopt y MLflow (2,50 puntos · ~35 min)

Trabaja sobre la tabla Delta `data/lake/gold/hecho_cotizacion`, filtrando únicamente las sesiones de **`BBVA.MC`** (y descartando nulos en las columnas de entrada del modelo). Registra los experimentos en MLflow local (`mlruns/` dentro de tu proyecto).

- **Ej3-a (1,00 pts) — Pipeline reproducible con KMeans y MLflow:**
  - Crea una función reutilizable en el modelo que construya un **Pipeline** de Spark MLlib con las etapas:
    `VectorAssembler` → `StandardScaler` → `KMeans`.
  - Utiliza como variables de entrada: `["Open", "Close", "Rango_Dia_Pct", "Volume"]`.
  - Entrena con `k = 3` y `seed = 42` sobre las sesiones de `BBVA.MC`, evalúa con `ClusteringEvaluator` (`metricName="silhouette"`, apuntando a la columna de features escaladas) y registra la ejecución en el experimento de MLflow `kmeans_bbva_base` guardando: parámetros (`ticker`, `k`, `seed`), métrica (`silhouette`) y el modelo entrenado (`mlflow.spark.log_model`).
  - **Muestra:** el valor de `silhouette` obtenido y el reparto de filas por clúster (`groupBy("prediction").count()`).
  - **Comenta:** por qué es necesario incluir `StandardScaler` antes de `KMeans` cuando se mezclan variables como `Close` y `Volume`.

- **Ej3-b (1,00 pts) — Optimización de hiperparámetros con Hyperopt + MLflow:**
  - Partiendo del pipeline anterior, implementa una búsqueda automática con **Hyperopt** (`fmin`, `tpe.suggest`, `max_evals = 5`) para encontrar el mejor número de clústeres `k` entre **2 y 6** (`hp.quniform("k", 2, 6, 1)`), maximizando `silhouette`.
  - Fija **las dos semillas** (la del modelo `KMeans` y `rstate=np.random.default_rng(42)` en `fmin`).
  - Registra cada intento como una run en un experimento distinto de MLflow llamado `kmeans_bbva_hyperopt`.
  - **Muestra:** el mejor valor de `k` seleccionado por Hyperopt.
  - **Comenta:** qué fuente de aleatoriedad fija cada una de las dos semillas.

- **Ej3-c (0,50 pts) — Consulta y comparación de runs en MLflow:**
  - Crea una función reutilizable que recupere todas las runs del experimento `kmeans_bbva_hyperopt` (`mlflow.search_runs`), las ordene de mayor a menor `silhouette` y muestre por pantalla `run_id`, `k` y `silhouette` de cada run.

- **Ej3-d (opcional, +0,50 pts) — Feature Store versionado y reproducibilidad:**
  - Crea funciones en el modelo para guardar el DataFrame de features de `BBVA.MC` en Delta (`data/lake/features/bbva`) con una columna explícita `version = 1`, recuperar esa versión, reentrenar el pipeline con el mejor `k` del `Ej3-b` y comprobar que la `silhouette` obtenida es idéntica.
  - **Comenta:** cómo garantiza esto la reproducibilidad en un sistema MLOps.
