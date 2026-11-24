# Examen Simulado 2 (Nivel Medio) — Consumo eléctrico por Comunidades Autónomas

- **Duración orientativa:** 2 horas (120 minutos)
- **Puntuación total:** 10,0 puntos (+ hasta 0,5 puntos extra en apartados opcionales, tope 10,0)
- **Entorno permitido:** VS Code con *Spark & Hive Tools*, Power BI Desktop y la hoja resumen con los nombres de las funciones. Sin acceso a IA ni a internet.

---

## Tabla de puntuación y tiempos orientativos

| Parte | Contenido | Ejercicios | Puntuación | Tiempo orientativo |
|---|---|---|---|---|
| **Parte A** | MVC en PySpark + Delta Lake (unpivot, fechas 2 formatos, comas, MERGE incremental, DELETE + time travel, gold en estrella) | `Ej1-a` a `Ej1-e` | **5,00 pts** | 60 min |
| **Parte B** | Power BI Desktop sobre gold con DAX intermedio (`CALCULATE`, `DIVIDE`, `TOTALYTD`, histograma con bins) | `Ej2-a` a `Ej2-d` | **2,50 pts** | 30 min |
| **Parte C** | ML no supervisado: `GaussianMixture` con probabilidades + Pipeline + Hyperopt + MLflow | `Ej3-a` a `Ej3-c` (`Ej3-d` opc.) | **2,50 pts** (+0,50 opc.) | 30 min |
| **TOTAL** | | | **10,00 pts** | **120 min** |

---

## Normativa obligatoria de entrega y código

> [!CAUTION]
> Respeta el patrón MVC, usa exclusivamente rutas relativas, crea `SparkSession` en un módulo aparte (`src/config/spark_session.py`), etiqueta cada bloque con `# EjX-y` + `print("EjX-y")` e imprime únicamente lo solicitado.

- **Qué entregar:** proyecto MVC completo ejecutable (`python main.py`), archivo `.pbix` de Power BI Desktop y memoria breve con capturas/justificaciones de la Parte B.

---

## Descripción de los datos de entrada

Los ficheros están en `datos/examen2/` (accede a ellos mediante rutas relativas desde tu proyecto):

| Fichero | Formato / Separador | Columnas / Campos | Notas y defectos conocidos |
|---|---|---|---|
| `consumo_ccaa_ancho.csv` | CSV **ancho**, separador `;`, cabecera | `Fecha`, `Andalucia`, `Cataluna`, `Madrid`, `Valencia`, `Galicia`, `Castilla_y_Leon`, `Pais_Vasco`, `Aragon` | Consumo eléctrico diario (en MWh) de 8 CCAA del `2025-01-01` al `2025-05-31`. **Defectos:** formato ancho (cada CCAA es una columna), fechas mezcladas en 2 formatos (`yyyy-MM-dd` y `dd/MM/yyyy`), decimales con coma (`,`) mezclados con punto (`.`), celdas `"N/A"` o vacías, y filas duplicadas. |
| `consumo_ccaa_actualizacion.csv` | CSV **ancho**, separador `;`, cabecera | Mismas columnas que el fichero base | Lote incremental de 20 días (`2025-05-22` a `2025-06-10`): incluye **5 días repetidos idénticos**, **5 días con valores corregidos** (+5 % de ajuste consolidado) y **10 días nuevos** de junio. También presenta los mismos defectos de formato de fecha y coma decimal. |
| `ccaa_info.json` | JSON (array de objetos) | `codigo_ccaa`, `nombre_ccaa`, `zona`, `poblacion_miles`, `capacidad_renovable_mw` | Metadatos de las 8 CCAA. **Defectos:** `nombre_ccaa` tiene espacios, mayúsculas/minúsculas variadas, tildes y alias distintos a los del CSV (p. ej. `"  ANDALUCÍA "`, `"C. Valenciana"`, `"Castilla y León"`, `"País Vasco"`). |

---

## Parte A — Arquitectura MVC en PySpark y Delta Lake (5,00 puntos · ~60 min)

Organiza el código en `main.py`, `src/config/{spark_session.py, paths.py}`, `src/models/`, `src/views/console_view.py` y `src/controllers/`.

- **Ej1-a (0,75 pts) — Ingesta en bronze (Delta):**
  - Lee `consumo_ccaa_ancho.csv` (todo como texto, `header=True`, `sep=";"`) y `ccaa_info.json` (`multiline=True`) y guárdalos en crudo en `data/lake/bronze/consumo_ancho` y `data/lake/bronze/ccaa` en formato **Delta**.
  - **Muestra:** el esquema y el número de filas de ambas tablas bronze.
  - **Comenta:** por qué el formato ancho (`consumo_ccaa_ancho.csv`) es problemático para trabajar en PySpark y Parquet y qué transformación conviene aplicar antes de analizarlo.

- **Ej1-b (1,25 pts) — Limpieza y transformación a capa silver (`unpivot` + normalización):**
  - Crea funciones reutilizables en el modelo para:
    1. **Transformar `bronze/consumo_ancho` → `data/lake/silver/consumo`:**
       - Aplica **`unpivot`** dejando `Fecha` como columna identificadora y convirtiendo las 8 columnas de CCAA en dos columnas: `CCAA` y `Consumo_MWh`.
       - Parsea la columna `Fecha` soportando **ambos formatos** (`yyyy-MM-dd` y `dd/MM/yyyy`) sin perder ninguna fila válida.
       - Limpia `Consumo_MWh`: reemplaza `,` por `.`, trata `"N/A"` y cadenas vacías como nulos, castea a `double`, elimina filas con nulos y elimina duplicados por `(Fecha, CCAA)`.
    2. **Normalizar `bronze/ccaa` → `data/lake/silver/ccaa`:**
       - Limpia y normaliza `nombre_ccaa` creando la clave `CCAA` exactamente compatible con las columnas despivotadas (elimina espacios, tildes y unifica los alias como `"C. Valenciana"` → `"Valencia"`, `"Castilla y León"` → `"Castilla_y_Leon"`, `"País Vasco"` → `"Pais_Vasco"`).
  - **Muestra:** el número de filas en bronze y en silver, el esquema de `silver/consumo`, las 8 filas de `silver/ccaa`, y verifica mediante un `left_anti` join que **0 filas** de `silver/consumo` se quedan sin pareja en `silver/ccaa`.

- **Ej1-c (1,00 pts) — Carga incremental con `MERGE` (inserción + actualización):**
  - Lee `consumo_ccaa_actualizacion.csv`, aplícale exactamente la **misma función de limpieza y `unpivot`** del modelo usada en el `Ej1-b`, y ejecútale un **`MERGE`** sobre `data/lake/silver/consumo` por clave `(Fecha, CCAA)` con `whenMatchedUpdateAll()` y `whenNotMatchedInsertAll()`.
  - Comprueba antes y después el valor de `Consumo_MWh` para `('2025-05-29', 'Madrid')` (un día corregido) y el total de filas.
  - Ejecuta el `MERGE` **una segunda vez** con los mismos datos.
  - **Muestra:** conteo de filas antes del primer MERGE, tras el primer MERGE y tras el segundo MERGE; valor antes y después para `('2025-05-29', 'Madrid')`.
  - **Comenta:** qué ha ocurrido con las filas repetidas, las corregidas y las nuevas, y por qué la segunda ejecución demuestra idempotencia.

- **Ej1-d (0,75 pts) — `DELETE`, Time Travel y `RESTORE`:**
  - Registra la versión actual de `data/lake/silver/consumo`.
  - Elimina con `DELETE` todos los registros de `CCAA = 'Aragon'`.
  - Muestra el conteo antes y después del borrado, el `history()` de la tabla, y comprueba leyendo con `versionAsOf` la versión previa que las filas de `Aragon` siguen recuperables.
  - Finalmente, devuelve la tabla a su estado previo al borrado con `restoreToVersion` para no perder `Aragon` al construir `gold`.
  - **Muestra:** filas antes/después del `DELETE`, `history()`, conteo leído con `versionAsOf` y conteo final tras `RESTORE`.

- **Ej1-e (1,25 pts) — Capa gold en estrella y export Parquet:**
  - Construye las tablas de `data/lake/gold/` (Delta):
    - `hecho_consumo`: cruza `silver/consumo` con `silver/ccaa` por `CCAA` y añade dos métricas derivadas:
      - `Consumo_Por_Habitante_kWh = Consumo_MWh / poblacion_miles` *(nota: 1 MWh / 1.000 hab = 1 kWh/hab)*.
      - `Ratio_Consumo_Renovable = Consumo_MWh / capacidad_renovable_mw`.
    - `dim_ccaa`: `CCAA`, `codigo_ccaa`, `zona`, `poblacion_miles`, `capacidad_renovable_mw`.
    - `dim_fecha`: una fila por fecha con `Fecha`, `Anio`, `Trimestre`, `Mes`, `Nombre_Mes`, `Dia_Semana`, `Dia_Semana_Num` (1=lunes…7=domingo) y `Es_Fin_Semana` (booleano: `True` para sábado y domingo).
  - Exporta las tres tablas a Parquet (`coalesce(1)`) en `data/export/gold/<tabla>`.
  - **Muestra:** el conteo de filas exportadas de cada tabla y las 5 primeras filas de `hecho_consumo`.

---

## Parte B — Power BI Desktop con DAX intermedio (2,50 puntos · ~30 min)

Trabaja sobre `data/export/gold/`.

- **Ej2-a (0,50 pts) — Importación y modelo en estrella:**
  - Importa `hecho_consumo`, `dim_ccaa` y `dim_fecha` con el conector **Carpeta** (filtrar `.parquet`, combinar, quitar `Source.Name`, revisar tipos).
  - Crea las relaciones `*:1` (`dim_ccaa[CCAA]` → `hecho_consumo[CCAA]` y `dim_fecha[Fecha]` → `hecho_consumo[Fecha]`) y marca `dim_fecha` como **tabla de fechas**.

- **Ej2-b (1,00 pts) — Medidas DAX intermedias (`CALCULATE`, `DIVIDE`, `TOTALYTD`):**
  - Crea en `hecho_consumo` las siguientes medidas DAX:
    1. `Consumo Total MWh`: suma de `Consumo_MWh`.
    2. `Consumo Medio Diario MWh`: promedio de `Consumo_MWh`.
    3. `Consumo Fin de Semana MWh`: usando `CALCULATE`, consumo total únicamente en días con `dim_fecha[Es_Fin_Semana] = TRUE()`.
    4. `% Consumo Fin de Semana`: cociente entre `Consumo Fin de Semana MWh` y `Consumo Total MWh` usando `DIVIDE` (formato porcentaje).
    5. `Consumo YTD MWh`: acumulado anual hasta la fecha usando `TOTALYTD` sobre `dim_fecha[Fecha]`.

- **Ej2-c (0,50 pts) — Visualizaciones e histograma con bins:**
  - Añade 3 tarjetas KPI (`Consumo Total MWh`, `% Consumo Fin de Semana`, `Consumo YTD MWh`).
  - Añade un **segmentador** por `dim_ccaa[zona]`.
  - Crea un **gráfico de líneas** comparando la evolución mensual de `Consumo Total MWh` y `Consumo YTD MWh`.
  - Crea un **histograma con bins** sobre `hecho_consumo[Consumo_MWh]` (Nuevo grupo → Discretizar, tamaño de bin `10000` o `10` discretizaciones) representado con un gráfico de columnas (Eje X: bins, Eje Y: recuento de `Consumo_MWh`).
  - Crea un **gráfico de barras** de `Consumo Medio Diario MWh` por `dim_ccaa[CCAA]`.

- **Ej2-d (0,50 pts) — Razonamiento y análisis:**
  - Explica qué hace `CALCULATE` en `Consumo Fin de Semana MWh` frente a aplicar un filtro en un visual, y por qué es buena práctica usar `DIVIDE(a, b, 0)` en lugar de `a / b`.
  - Comenta la forma del histograma de `Consumo_MWh` (¿es unimodal o multimodal? ¿por qué?) y compara el consumo medio de fines de semana frente a laborables.

---

## Parte C — Aprendizaje no supervisado: GaussianMixture con probabilidades + Hyperopt + MLflow (2,50 puntos · ~30 min)

Trabaja sobre `data/lake/gold/hecho_consumo` (descartando posibles nulos en las columnas de entrada). Configura MLflow en local (`mlruns/`).

- **Ej3-a (1,00 pts) — Pipeline con `GaussianMixture` y análisis de probabilidades:**
  - Construye un **Pipeline** reutilizable: `VectorAssembler` → `StandardScaler` → `GaussianMixture`.
  - Variables de entrada: `["Consumo_MWh", "Consumo_Por_Habitante_kWh", "Ratio_Consumo_Renovable"]`.
  - Entrena con `k = 3`, `seed = 42` y registra el experimento en MLflow (`gmm_consumo_base`), guardando parámetros (`k`, `seed`), métricas (`silhouette` con `ClusteringEvaluator` y `log_likelihood` desde `gmm_model.summary.logLikelihood`) y el modelo (`mlflow.spark.log_model`).
  - Extrae la **probabilidad máxima** de pertenencia de cada observación a partir de la columna `probability` (p. ej. usando `vector_to_array` y `F.array_max`) y cuenta cuántos registros son **ambiguos** (`prob_max < 0.70`).
  - **Muestra:** los pesos de los componentes (`weights`), `log_likelihood`, `silhouette`, número de registros ambiguos y 5 filas con `Fecha`, `CCAA`, `prediction`, `prob_max` y `probability`.
  - **Comenta:** qué ventaja aporta la asignación probabilística de GMM frente a la asignación dura de KMeans.

- **Ej3-b (1,00 pts) — Búsqueda de hiperparámetros con Hyperopt + MLflow:**
  - Optimiza con **Hyperopt** (`tpe.suggest`, `max_evals = 6`) el número de componentes `k` entre **2 y 6** (`hp.quniform("k", 2, 6, 1)`) y `maxIter` en `[50, 100]` (`hp.choice`), maximizando `silhouette`.
  - Fija ambas semillas (`seed = 42` en GMM y `rstate=np.random.default_rng(42)` en `fmin`).
  - Registra cada intento en el experimento de MLflow `gmm_consumo_hyperopt`, guardando `k`, `maxIter`, `silhouette` y `log_likelihood`.
  - **Muestra:** la mejor configuración encontrada por Hyperopt.

- **Ej3-c (0,50 pts) — Comparativa de runs y criterio de selección de `k`:**
  - Recupera todas las runs del experimento `gmm_consumo_hyperopt` con `mlflow.search_runs`, ordénalas de mayor a menor `silhouette` e imprime `run_id`, `k`, `maxIter`, `silhouette` y `log_likelihood`.
  - **Comenta:** si el `k` con mayor `silhouette` coincide con el de mayor `log_likelihood` y por qué maximizar únicamente la `log_likelihood` sin penalización (como AIC/BIC) tiende a preferir valores altos de `k`.

- **Ej3-d (opcional, +0,50 pts) — Perfilado de clústeres:**
  - Reentrena con el mejor `k` encontrado y muestra, agrupado por `prediction`, el número de filas y la media de `Consumo_MWh`, `Consumo_Por_Habitante_kWh` y `Ratio_Consumo_Renovable`, interpretando qué perfil de CCAA representa cada clúster.
