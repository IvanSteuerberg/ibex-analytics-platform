# Examen Simulado 3 (Nivel Difícil) — Red de sensores IoT de calidad del aire y tráfico urbano

- **Duración orientativa:** 2 horas (120 minutos)
- **Puntuación total:** 10,0 puntos (+ hasta 0,5 puntos extra en apartados opcionales, tope 10,0)
- **Entorno permitido:** VS Code con *Spark & Hive Tools*, Power BI Desktop y la hoja resumen con los nombres de las funciones. Sin acceso a IA ni a internet.

---

## Tabla de puntuación y tiempos orientativos

| Parte | Contenido | Ejercicios | Puntuación | Tiempo orientativo |
|---|---|---|---|---|
| **Parte A** | MVC en PySpark + Delta avanzado (3 fuentes, `mergeSchema`, anti-joins + corrección de huérfanos, funciones ventana, `RESTORE`, `dim_fecha` completa, estrella) | `Ej1-a` a `Ej1-e` (`Ej1-f` opc.) | **5,00 pts** (+0,50 opc.) | 60 min |
| **Parte B** | Power BI Desktop avanzado (`RANKX`, `% sobre total`, comparativa mes anterior, ordenar por columna, visual de clusters) | `Ej2-a` a `Ej2-d` | **2,50 pts** | 30 min |
| **Parte C** | MLOps avanzado: Feature Store versionado (`v1` y `v2`), Hyperopt eligiendo entre `KMeans` y `GMM` (`hp.choice` con subespacios), multi-experimento MLflow y export de predicciones a Power BI | `Ej3-a` a `Ej3-d` | **2,50 pts** | 30 min |
| **TOTAL** | | | **10,00 pts** | **120 min** |

---

## Normativa obligatoria de entrega y código

> [!CAUTION]
> Arquitectura MVC estricta (`src/config/`, `src/models/`, `src/views/`, `src/controllers/`, `main.py`), `spark_session.py` independiente, rutas exclusivamente relativas, etiquetas `# EjX-y` + `print("EjX-y")` y salidas estrictamente limitadas a lo pedido.

- **Qué entregar:** proyecto MVC ejecutable (`python main.py`), archivo `.pbix` conectado a la gold y a `predicciones_clusters`, y breve informe con capturas y justificaciones de la Parte B.

---

## Descripción de los datos de entrada

Los ficheros están en `datos/examen3/` (usa siempre rutas relativas):

| Fichero | Formato / Separador | Columnas / Campos | Notas y defectos conocidos |
|---|---|---|---|
| `lecturas_sensores_q1.csv` | CSV, separador `,`, cabecera | `fecha`, `sensor_id`, `pm25`, `no2`, `ruido_db`, `flujo_vehiculos` | Lecturas diarias del primer trimestre de 2025 (`2025-01-01` a `2025-03-31`). Contiene: filas duplicadas, valores imposibles negativos (`pm25 < 0` o `flujo_vehiculos < 0`), comas decimales ocasionales en `pm25`, nulos en `pm25`/`no2` y **2 sensores huérfanos** (`SENS-98`, `SENS-99`) no presentes en el catálogo. |
| `lecturas_sensores_q2_nuevo_esquema.csv` | CSV, separador `,`, cabecera | `fecha`, `sensor_id`, `pm25`, `no2`, `ruido_db`, `flujo_vehiculos`, **`temperatura_c`** | Lecturas de abril de 2025 (`2025-04-01` a `2025-04-30`). **Esquema evolucionado:** añade la columna `temperatura_c`. |
| `catalogo_sensores.json` | JSON (array de objetos) | `sensor_id`, `modelo`, `zona_id`, `anio_instalacion`, `estado` | 11 sensores: 8 activos con lecturas (`SENS-01` a `SENS-08`) y **3 en mantenimiento sin lecturas** (`SENS-11`, `SENS-12`, `SENS-13`). |
| `zonas_ciudad.csv` | CSV, separador `;`, cabecera | `zona_id`, `nombre_zona`, `tipo_zona`, `superficie_km2`, `poblacion` | Metadatos de las 4 zonas urbanas (`Z01`–`Z04`). **Defecto:** `zona_id` contiene espacios y minúsculas (`" z01 "`, `"z03 "`). |

---

## Parte A — Arquitectura MVC en PySpark y Delta Lake avanzado (5,00 puntos · ~60 min)

- **Ej1-a (0,75 pts) — Ingesta de 3 fuentes en bronze y evolución de esquema (`mergeSchema`):**
  1. Carga `lecturas_sensores_q1.csv`, `catalogo_sensores.json` y `zonas_ciudad.csv` en `data/lake/bronze/lecturas`, `bronze/sensores` y `bronze/zonas` (Delta).
  2. Lee `lecturas_sensores_q2_nuevo_esquema.csv` e intenta añadirlo en modo `append` a `bronze/lecturas` **sin** `mergeSchema`: captura `AnalysisException` y muestra solo la primera línea del error.
  3. Repite el `append` activando `option("mergeSchema", "true")`.
  - **Muestra:** filas de `bronze/lecturas` antes y después, la primera línea del error capturado y el esquema final de `bronze/lecturas`.
  - **Comenta:** qué valor queda en la columna `temperatura_c` para las filas antiguas de Q1 y por qué existe *schema enforcement* por defecto en Delta.

- **Ej1-b (1,00 pts) — Auditoría con anti-joins y corrección de huérfanos:**
  - Usando funciones reutilizables de anti-join (`left_anti`) sobre los datos de bronze:
    1. Detecta las lecturas cuyo `sensor_id` **no existe** en `bronze/sensores` (sensores huérfanos). Muestra los `sensor_id` huérfanos y cuántas filas aporta cada uno.
    2. Detecta los sensores de `bronze/sensores` que **no tienen ninguna lectura** en `bronze/lecturas`. Muéstralos.
  - **Corrección en silver:** limpia `zonas` (normalizando `zona_id` con `trim` + `upper`, casteando `superficie_km2` a `double` y `poblacion` a `int`, y añadiendo una fila auxiliar `Z00` / `"Zona Desconocida"` para integridad referencial) y limpia `sensores` añadiendo automáticamente los `sensor_id` huérfanos detectados con `modelo="Desconocido"`, `zona_id="Z00"`, `estado="No registrado"`. Guarda en `data/lake/silver/zonas` y `data/lake/silver/sensores`.
  - Verifica con un nuevo `left_anti` que ya quedan **0 lecturas huérfanas** frente a `silver/sensores`.
  - **Comenta:** por qué en muchos sistemas analíticos conviene registrar un miembro "Desconocido" en la dimensión en lugar de descartar directamente las lecturas huérfanas.

- **Ej1-c (1,25 pts) — Limpieza de lecturas a silver y funciones ventana (`lag`, media móvil, `rank`):**
  - Limpia `bronze/lecturas` en `data/lake/silver/lecturas`:
    - Convierte `fecha` a `date`, reemplaza `,` por `.` en `pm25`, castea `pm25`, `no2`, `ruido_db` y `temperatura_c` a `double`, y `flujo_vehiculos` a `int`.
    - Elimina filas con nulos en las columnas obligatorias (`fecha`, `sensor_id`, `pm25`, `no2`, `ruido_db`, `flujo_vehiculos`) — **conservando** `temperatura_c` aunque sea nulo en Q1.
    - Descarta valores imposibles (`pm25 < 0`, `no2 < 0`, `ruido_db < 0` o `flujo_vehiculos < 0`) y elimina duplicados por `(fecha, sensor_id)`.
  - Añade tres columnas calculadas con **funciones ventana**:
    1. `pm25_anterior` (`lag` sobre ventana particionada por `sensor_id` y ordenada por `fecha`) y `delta_pm25 = pm25 - pm25_anterior`.
    2. `pm25_media_movil_7d`: media móvil de los últimos 7 días (actual y 6 anteriores: `rowsBetween(-6, 0)`) por `sensor_id`.
    3. `rank_contaminacion_dia`: ranking (`dense_rank`) de mayor a menor `pm25` dentro de cada `fecha` (`Window.partitionBy("fecha").orderBy(F.desc("pm25"))`).
  - **Muestra:** conteo bronze vs silver y las 10 primeras filas (ordenadas por `fecha`) del sensor `SENS-01` mostrando `fecha`, `pm25`, `pm25_anterior`, `delta_pm25`, `pm25_media_movil_7d` y `rank_contaminacion_dia`.

- **Ej1-d (0,75 pts) — Incidencia simulada (`DELETE`) y recuperación con `RESTORE`:**
  - Guarda la versión actual de `data/lake/bronze/lecturas`.
  - Simula un borrado accidental ejecutando `DELETE` para `CAST(REPLACE(pm25, ',', '.') AS DOUBLE) > 40`.
  - Muestra el conteo antes y después del borrado y el `history()`.
  - Restaura `bronze/lecturas` a la versión anterior con `restoreToVersion` y comprueba que el conteo coincide exactamente con el original.

- **Ej1-e (1,25 pts) — Modelo en estrella con `dim_fecha` completa y export Parquet:**
  - Construye la capa **gold** en Delta (`data/lake/gold/`):
    - `dim_fecha` **completa y continua sin huecos** desde la fecha mínima hasta la máxima de `silver/lecturas` (usando `F.sequence` + `F.explode`), con las columnas: `fecha`, `anio`, `trimestre`, `mes`, `nombre_mes`, `semana_anio`, `dia_semana`, `dia_semana_num` (1=lunes…7=domingo), `es_fin_semana` y `anio_mes` (`yyyy-MM`).
    - `dim_sensor`: `sensor_id`, `modelo`, `zona_id`, `anio_instalacion`, `estado`.
    - `dim_zona`: `zona_id`, `nombre_zona`, `tipo_zona`, `superficie_km2`, `poblacion`.
    - `hecho_lectura`: `silver/lecturas` enriquecido con `zona_id` (desde `silver/sensores`) para formar una estrella pura alrededor de `hecho_lectura`.
  - Exporta las 4 tablas a Parquet (`coalesce(1)`) en `data/export/gold/<tabla>`.
  - **Muestra:** el conteo de filas de cada tabla exportada y verifica que `dim_fecha` tiene exactamente todos los días del periodo sin huecos.

- **Ej1-f (opcional, +0,50 pts):** Comenta cómo afecta la columna `temperatura_c` (nula en Q1 y rellena en Q2 tras `mergeSchema`) al diseño de medidas en Power BI y al entrenamiento de modelos en Spark MLlib, e indica dos estrategias válidas para gestionarla.

---

## Parte B — Power BI Desktop avanzado sobre gold y clústeres (2,50 puntos · ~30 min)

Trabaja sobre las tablas Parquet de `data/export/gold/` (incluyendo `predicciones_clusters` generada al final de la Parte C).

- **Ej2-a (0,50 pts) — Modelo en estrella y *Ordenar por columna*:**
  - Importa `hecho_lectura`, `dim_sensor`, `dim_zona`, `dim_fecha` y `predicciones_clusters` con el conector **Carpeta**.
  - Configura las relaciones `*:1` hacia `hecho_lectura` (y vincula `predicciones_clusters` con `dim_sensor` y `dim_fecha` si procede, o utilízala en una página dedicada de clustering para evitar relaciones ambiguas). Marca `dim_fecha` como tabla de fechas.
  - Configura **Ordenar por columna**:
    - `dim_fecha[dia_semana]` ordenado por `dim_fecha[dia_semana_num]`.
    - `dim_fecha[nombre_mes]` ordenado por `dim_fecha[mes]`.

- **Ej2-b (1,00 pts) — DAX avanzado (`RANKX`, `% sobre total`, comparativa periodo anterior):**
  - Crea en `hecho_lectura` las siguientes medidas DAX:
    1. `PM25 Medio`: promedio de `pm25`.
    2. `Lecturas Totales`: número de filas de `hecho_lectura`.
    3. `% Lecturas sobre Total`: porcentaje de lecturas de la zona respecto al total de todas las zonas (usando `DIVIDE`, `CALCULATE` y `ALL(dim_zona)`).
    4. `Ranking Zona PM25`: ranking descendente de las zonas según `PM25 Medio` usando `RANKX(ALL(dim_zona[nombre_zona]), [PM25 Medio], , DESC, DENSE)`.
    5. `PM25 Mes Anterior`: valor de `PM25 Medio` en el mes anterior usando `CALCULATE([PM25 Medio], PREVIOUSMONTH(dim_fecha[fecha]))`.
    6. `Variación PM25 MoM %`: variación porcentual respecto al mes anterior (`DIVIDE([PM25 Medio] - [PM25 Mes Anterior], [PM25 Mes Anterior])`).

- **Ej2-c (0,50 pts) — Visual de clústeres y matriz analítica:**
  - Crea una **matriz/tabla** con `dim_zona[nombre_zona]` en filas y las medidas `PM25 Medio`, `Ranking Zona PM25`, `% Lecturas sobre Total`, `PM25 Mes Anterior` y `Variación PM25 MoM %` (con un segmentador de `dim_fecha[nombre_mes]`).
  - Crea un **gráfico de líneas** de `PM25 Medio` por `dim_fecha[dia_semana]` (comprobando que el orden es lunes → domingo gracias a *Ordenar por columna*).
  - Crea un **visual de clústeres** (gráfico de dispersión o burbujas) sobre `predicciones_clusters`: eje X = `flujo_vehiculos`, eje Y = `pm25`, tamaño = `ruido_db` (opcional), leyenda = `prediction` (convertida a texto/categoría para colorear cada clúster).

- **Ej2-d (0,50 pts) — Justificación técnica:**
  - Explica por qué es obligatorio usar `ALL(...)` dentro de `RANKX` y de `% Lecturas sobre Total`.
  - Explica por qué las funciones de inteligencia de tiempo como `PREVIOUSMONTH` requieren una `dim_fecha` continua sin huecos.
  - Interpreta los clústeres observados en el gráfico de dispersión relacionándolos con los tipos de zona urbana.

---

## Parte C — MLOps avanzado: Feature Store versionado, AutoML con Hyperopt (KMeans vs GMM), MLflow y export a Power BI (2,50 puntos · ~30 min)

Trabaja sobre `data/lake/gold/hecho_lectura` y configura MLflow local en `mlruns/`.

- **Ej3-a (0,50 pts) — Feature Store con versiones (`v1` y `v2`):**
  - Crea funciones reutilizables para escribir y leer versiones en un Feature Store Delta (`data/lake/features/sensores`) con columna explícita `version`:
    - **Versión 1 (`version = 1`):** clave `(fecha, sensor_id, zona_id)` + 3 features: `["pm25", "no2", "flujo_vehiculos"]`.
    - **Versión 2 (`version = 2`):** guarda con `mergeSchema=True` la clave + 5 features: `["pm25", "no2", "flujo_vehiculos", "ruido_db", "pm25_media_movil_7d"]` (sin nulos).
  - **Muestra:** el esquema del Feature Store y el conteo de filas por `version`.

- **Ej3-b (1,00 pts) — Hyperopt eligiendo algoritmo y subespacios (`KMeans` vs `GaussianMixture`):**
  - Construye una función objetivo con **Pipeline** (`VectorAssembler` → `StandardScaler` → modelo elegido) que soporte **tanto `KMeans` como `GaussianMixture`** a partir de un espacio de búsqueda **`hp.choice` con subespacios anidados**:
    - Rama `"kmeans"`: `k` en `2..5` (`hp.quniform`), `maxIter` en `[20, 40]` (`hp.choice`).
    - Rama `"gmm"`: `k` en `2..5` (`hp.quniform`), `maxIter` en `[30, 60]` (`hp.choice`).
  - Ejecuta la búsqueda (`tpe.suggest`, `max_evals = 6`, fijando ambas semillas) sobre **ambas versiones del Feature Store** en dos experimentos separados de MLflow:
    - `sensores_features_v1` (sobre `version = 1`, 3 features).
    - `sensores_features_v2` (sobre `version = 2`, 5 features).
  - Registra en cada run: `algoritmo`, `k`, `maxIter`, `feature_version`, `silhouette` y la métrica específica del modelo (`training_cost` en KMeans o `log_likelihood` en GMM).
  - **Muestra:** el resumen de la mejor configuración devuelta por Hyperopt en cada experimento.

- **Ej3-c (0,50 pts) — Recuperar experimentos, ordenar runs y elegir el mejor por experimento:**
  - Crea una función reutilizable que liste todos los experimentos disponibles (`mlflow.search_experiments`), recupere y ordene sus runs por `silhouette` descendente, e imprima:
    1. Todas las runs ordenadas de cada experimento (`run_id`, `algoritmo`, `k`, `maxIter`, `silhouette`).
    2. Una tabla/resumen comparativo con la **mejor run de cada experimento** (`v1` vs `v2`).
  - **Comenta:** si añadir `ruido_db` y `pm25_media_movil_7d` (`v2`) mejora o empeora la cohesión/separación (`silhouette`) respecto a `v1` y qué algoritmo ganó.

- **Ej3-d (0,50 pts) — Reentrenamiento ganador y exportación de predicciones a Power BI:**
  - Selecciona automáticamente la mejor configuración global (experimento, `feature_version`, `algoritmo`, `k`, `maxIter`), reentrena el pipeline con la misma semilla fija y genera las predicciones sobre las lecturas de esa versión.
  - Exporta a Parquet (`coalesce(1)`) en `data/export/gold/predicciones_clusters` un DataFrame plano apto para Power BI (sin columnas de tipo Vector) con: `fecha`, `sensor_id`, `zona_id`, `pm25`, `no2`, `ruido_db`, `flujo_vehiculos`, `prediction` (y `prob_max` si el modelo ganador es GMM).
  - **Muestra:** número de registros y promedios de `pm25`, `no2`, `ruido_db` y `flujo_vehiculos` por clúster (`prediction`), y confirma el conteo exportado a Parquet.
