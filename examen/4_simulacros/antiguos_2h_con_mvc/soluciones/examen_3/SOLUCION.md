# Solución — Examen Simulado 3 (Nivel Difícil): Red de sensores IoT urbanos

Esta carpeta contiene el **mini-proyecto MVC completo y ejecutable** para las Partes A y C, además de la solución detallada de la **Parte B (Power BI Desktop avanzado)**, respuestas de razonamiento, criterios de corrección y errores frecuentes.

---

## Ejecución del proyecto MVC (Partes A y C)

Desde `examen/4_simulacros/antiguos_2h_con_mvc/soluciones/examen_3/` con el entorno `aplicacion2026` activado:

```bash
python main.py
```

### Estructura del proyecto

- [main.py](main.py): secuencia de ejercicios etiquetados (`Ej1-a`..`Ej1-f`, `Ej3-a`..`Ej3-d`).
- [src/config/spark_session.py](src/config/spark_session.py): `SparkSession` local configurada con Delta Lake.
- [src/config/paths.py](src/config/paths.py): rutas relativas (`../../datos/examen3`, `data/lake/`, `data/export/gold/`, `mlruns/`).
- [src/models/delta_lake.py](src/models/delta_lake.py): operaciones genéricas de Delta Lake y export Parquet (`coalesce(1)`).
- [src/models/sensor_data.py](src/models/sensor_data.py): ingesta de las 3 fuentes, `left_anti` reutilizable, corrección de sensores huérfanos en dimensiones, limpieza segura para modo ANSI y funciones ventana (`lag`, media móvil 7d, `dense_rank`).
- [src/models/gold_data.py](src/models/gold_data.py): `dim_fecha` continua sin huecos (`sequence` + `explode`), `dim_sensor`, `dim_zona` y `hecho_lectura`.
- [src/models/ml_clustering.py](src/models/ml_clustering.py): Feature Store Delta con columna `version`, Pipeline dinámico (`KMeans` / `GaussianMixture`), Hyperopt con `hp.choice` anidado + `space_eval`, consulta multi-experimento (`mlflow.search_experiments`) y export plano de predicciones a Power BI.
- [src/views/console_view.py](src/views/console_view.py): salidas y comentarios por consola.
- [src/controllers/exam_controller.py](src/controllers/exam_controller.py): orquestación de todos los apartados.

> [!WARNING]
> **Notas técnicas verificadas en Spark 4.0.1 y MLflow 3.18.0:**
> 1. En el `DELETE` de `Ej1-d`, Spark 4.0 activa por defecto el modo ANSI (`spark.sql.ansi.enabled=true`), por lo que `CAST('' AS DOUBLE)` lanzaría error en filas con `pm25` vacío; usar `TRY_CAST(REPLACE(pm25, ',', '.') AS DOUBLE) > 40` evita el fallo.
> 2. En MLflow 3.18+, el tracking local usa `sqlite:///mlruns/mlflow.db` (el backend plano `file:///.../mlruns` requiere `MLFLOW_ALLOW_FILE_STORE=true`), y para listar experimentos se usa `mlflow.search_experiments()`.
> 3. Al usar `hp.choice` con subespacios anidados en Hyperopt, `fmin()` devuelve índices internos; **`space_eval(space, best_raw)`** traduce automáticamente el diccionario óptimo a los valores reales (`tipo`, `k`, `maxIter`).

---

## Resultados verificados de referencia (Partes A y C)

| Ejercicio | Resultado esperado tras ejecutar `python main.py` |
|---|---|
| `Ej1-a` | `append` sin `mergeSchema` lanza `AnalysisException` (`schema mismatch`). Con `mergeSchema=True`: `bronze/lecturas` pasa de **792** a **1.032 filas** incorporando `temperatura_c`. |
| `Ej1-b` | Anti-join lecturas→sensores detecta **2 huérfanos**: `SENS-98` (31 filas) y `SENS-99` (31 filas). Anti-join sensores→lecturas detecta **3 sensores sin lecturas**: `SENS-11`, `SENS-12`, `SENS-13` (en mantenimiento). Tras añadir `Z00` en `silver/zonas` y los 2 sensores en `silver/sensores`: **0 lecturas huérfanas**. |
| `Ej1-c` | `bronze/lecturas`: 1.032 → `silver/lecturas`: **1.008 filas** (descarta 8 valores negativos, 6 nulos obligatorios y 10 duplicados; conserva `temperatura_c` nula en Q1). Se muestran las 10 primeras filas de `SENS-01` con `pm25_anterior`, `delta_pm25`, `pm25_media_movil_7d` y `rank_contaminacion_dia`. |
| `Ej1-d` | Borrado simulado (`pm25 > 40`): 1.032 → **682 filas**. Tras `restoreToVersion`: vuelve exactamente a **1.032 filas**. |
| `Ej1-e` | Export Parquet (`coalesce(1)`): `hecho_lectura` (**1.008**), `dim_sensor` (**13**), `dim_zona` (**5**, incluye `Z00`), `dim_fecha` (**120** días naturales entre `2025-01-01` y `2025-04-30`, `Sin huecos: True`). |
| `Ej3-a` | Feature Store `data/lake/features/sensores`: `version=1` (**1.008 filas**, 3 features) + `version=2` (**1.008 filas**, 5 features vía `mergeSchema=True`). |
| `Ej3-b` y `Ej3-c` | `sensores_features_v1`: ganador **`gmm, k=3, maxIter=30`** (**Silhouette = `0.8577`**). `sensores_features_v2`: ganador **`gmm, k=3, maxIter=30`** (**Silhouette = `0.8880`**). Añadir `ruido_db` y `pm25_media_movil_7d` mejora la separación en `+0,0303`. |
| `Ej3-d` | Export `predicciones_clusters`: **1.008 filas** (con `prob_max`). Perfiles de los 3 clústeres: **Clúster 0** (268 reg., residencial tranquilo: `pm25=10,44`, `no2=16,03`, `ruido=47,57 dB`, `flujo=2.303`); **Clúster 1** (266 reg., zona mixta: `pm25=23,72`, `no2=35,27`, `ruido=60,81 dB`, `flujo=7.524`); **Clúster 2** (474 reg., tráfico intenso/industrial: `pm25=43,17`, `no2=60,42`, `ruido=72,91 dB`, `flujo=12.767`). |

---

## Solución de la Parte B — Power BI Desktop avanzado

### Ej2-a: Modelo en estrella y *Ordenar por columna*

1. **Importación:** Conectar con el conector **Carpeta** a cada subcarpeta de `data/export/gold/` (`hecho_lectura`, `dim_sensor`, `dim_zona`, `dim_fecha` y `predicciones_clusters`), filtrar `Extension = ".parquet"`, combinar, eliminar `Source.Name` y verificar tipos. En `predicciones_clusters`, cambiar `prediction` a tipo **Texto** (o crear una columna `"Clúster " & [prediction]`) para que Power BI la trate como categoría discreta en la leyenda.
2. **Relaciones del modelo en estrella:**
   - `dim_fecha[fecha]` → `hecho_lectura[fecha]` (`1:*`, filtro único).
   - `dim_sensor[sensor_id]` → `hecho_lectura[sensor_id]` (`1:*`, filtro único).
   - `dim_zona[zona_id]` → `hecho_lectura[zona_id]` (`1:*`, filtro único).
   - **Nota sobre `dim_sensor` y `dim_zona`:** como `hecho_lectura` ya incluye `zona_id`, **no** crees además una relación activa entre `dim_zona[zona_id]` y `dim_sensor[zona_id]` (generaría ambigüedad de caminos).
   - **Nota sobre `predicciones_clusters`:** para evitar conflictos con los filtros de la página principal, puedes dejarla como tabla independiente en una página dedicada ("Clustering ML") o vincularla solo con `dim_zona[zona_id]` (`1:*`, dirección única) y `dim_fecha[fecha]` (`1:*`, dirección única).
   - Marcar `dim_fecha` como **tabla de fechas** (`fecha`).
3. **Ordenar por columna** (en vista *Tabla* o *Informe* → panel *Datos* → pestaña *Herramientas de columnas* → **Ordenar por columna**):
   - Seleccionar `dim_fecha[dia_semana]` → ordenar por `dim_fecha[dia_semana_num]`.
   - Seleccionar `dim_fecha[nombre_mes]` → ordenar por `dim_fecha[mes]`.

### Ej2-b: Medidas DAX avanzadas

Crear en `hecho_lectura`:

```dax
PM25 Medio = AVERAGE(hecho_lectura[pm25])
```

```dax
Lecturas Totales = COUNTROWS(hecho_lectura)
```

```dax
% Lecturas sobre Total =
DIVIDE(
    [Lecturas Totales],
    CALCULATE([Lecturas Totales], ALL(dim_zona)),
    0
)
```
*(Formato: Porcentaje, 1–2 decimales.)*

```dax
Ranking Zona PM25 =
RANKX(
    ALL(dim_zona[nombre_zona]),
    [PM25 Medio],
    ,
    DESC,
    DENSE
)
```
*(Formato: Número entero.)*

```dax
PM25 Mes Anterior =
CALCULATE(
    [PM25 Medio],
    PREVIOUSMONTH(dim_fecha[fecha])
)
```

```dax
Variación PM25 MoM % =
DIVIDE(
    [PM25 Medio] - [PM25 Mes Anterior],
    [PM25 Mes Anterior]
)
```
*(Formato: Porcentaje, 2 decimales. Sin tercer argumento en `DIVIDE` para que enero —que no tiene mes anterior— aparezca en blanco en lugar de `-100 %` o `0 %`.)*

### Ej2-c: Visuales recomendados

1. **Matriz / Tabla analítica por zona:**
   - Filas: `dim_zona[nombre_zona]`.
   - Valores: `[PM25 Medio]`, `[Ranking Zona PM25]`, `[% Lecturas sobre Total]`, `[PM25 Mes Anterior]`, `[Variación PM25 MoM %]`.
   - Añadir un **segmentador** por `dim_fecha[nombre_mes]` (que aparecerá en orden enero → abril gracias a *Ordenar por columna*).
   - *Qué deberías ver:* Polígono Industrial (puesto 1, ~45 µg/m³) y Centro Histórico (puesto 2, ~40 µg/m³) lideran la contaminación; Parque Ribera cierra el ranking (~10,5 µg/m³). En enero `PM25 Mes Anterior` y `Variación PM25 MoM %` salen en blanco; de febrero a abril aparecen valores reales de variación mensual. En `Zona Desconocida` aparecen las lecturas de `SENS-98` y `SENS-99` (solo en enero), lo que hace visible el problema de catálogo.
2. **Gráfico de líneas por día de la semana:**
   - Eje X: `dim_fecha[dia_semana]` (ordenado lunes → domingo).
   - Eje Y: `[PM25 Medio]`.
   - *Qué deberías ver:* meseta alta de lunes a viernes y descenso claro (~15 %) los sábados y domingos por menor tráfico urbano.
3. **Visual de clústeres (gráfico de dispersión / burbujas sobre `predicciones_clusters`):**
   - Valores (detalle): `predicciones_clusters[fecha]` y `predicciones_clusters[sensor_id]` (o desactivar agregación para ver cada lectura).
   - Eje X: `predicciones_clusters[flujo_vehiculos]`.
   - Eje Y: `predicciones_clusters[pm25]`.
   - Tamaño (opcional, burbujas): `predicciones_clusters[ruido_db]`.
   - Leyenda: `predicciones_clusters[prediction]` (texto).
   - *Qué deberías ver:* tres nubes nítidamente separadas a lo largo de la diagonal creciente tráfico–contaminación–ruido, correspondiendo exactamente a los perfiles Residencial (Clúster 0), Mixto (Clúster 1) y Tráfico intenso/Industrial (Clúster 2).

### Ej2-d: Justificación técnica

- **Por qué hace falta `ALL(...)` en `RANKX` y `% Lecturas sobre Total`:** en cada fila de la tabla/matriz por `nombre_zona`, el contexto de filtro deja visible **una sola zona**. Sin `ALL(dim_zona)`, el denominador de `% Lecturas sobre Total` sería igual al numerador (siempre daría `100 %`), y `RANKX` compararía cada zona únicamente consigo misma (todas obtendrían puesto `1`). `ALL(...)` elimina el filtro de zona para evaluar todas las zonas juntas.
- **Por qué `PREVIOUSMONTH` exige una `dim_fecha` continua sin huecos:** las funciones de inteligencia de tiempo en DAX (`PREVIOUSMONTH`, `SAMEPERIODLASTYEAR`, `TOTALYTD`) desplazan conjuntos de fechas sobre la columna marcada como tabla de fechas. Si faltan días intermedios (por ejemplo, fines de semana o días sin lecturas), el motor puede devolver resultados incompletos o en blanco.
- **Interpretación de los clústeres:** la fuerte correlación positiva entre `flujo_vehiculos`, `ruido_db`, `no2` y `pm25` divide los sensores en tres regímenes operativos claros: zonas residenciales verdes (Clúster 0), zonas urbanas mixtas (Clúster 1) y corredores de tráfico intenso e industriales (Clúster 2).

---

## Respuestas de referencia a los "Comenta" (Partes A y C)

- **Ej1-a (`mergeSchema`):** Las filas antiguas de Q1 reciben `null` en `temperatura_c`. Delta aplica *schema enforcement* por defecto para evitar corrupciones silenciosas por escrituras accidentales con columnas mal nombradas o tipos incompatibles.
- **Ej1-b (huérfanos en la dimensión):** Crear un miembro `"Desconocido"` (`Z00` / `"No registrado"`) evita perder mediciones reales, preserva la integridad referencial `1:*` en Power BI y expone explícitamente las lecturas sin catalogar para que el equipo de operaciones las regularice.
- **Ej1-f (`temperatura_c` nula en Q1):** En Power BI, `AVERAGE` ignora los nulos automáticamente (pero deja Q1 en blanco); en MLlib, `VectorAssembler` lanza error ante nulos (`handleInvalid="error"` por defecto). Soluciones: (1) excluir `temperatura_c` en el modelo global o versionar un conjunto de features específico de Q2; (2) imputar valores faltantes (`Imputer`) o filtrar/saltar (`handleInvalid="skip"`).
- **Ej3-c (`v1` vs `v2`):** Separar experimentos en MLflow por versión de features permite comparar bajo el mismo espacio de búsqueda si las variables nuevas aportan señal: aquí `v2` (`0.8880`) supera a `v1` (`0.8577`), con `GMM (k=3)` ganador en ambos casos.

---

## Criterios de corrección y errores típicos

| Criterio | Peso | Errores típicos a evitar |
|---|---|---|
| `mergeSchema` + `TRY_CAST` en `DELETE` + `RESTORE` (`Ej1-a`, `Ej1-d`) | 1,50 pts | Olvidar capturar `AnalysisException` en el intento fallido; usar `CAST` en vez de `TRY_CAST` en Spark 4.0 ANSI mode ante cadenas vacías; usar `versionAsOf` creyendo que restaura la tabla. |
| Anti-joins + corrección de huérfanos (`Ej1-b`) | 1,00 pts | Hacer `left_anti` en el orden equivocado (al invertir izquierda y derecha se invierte el diagnóstico); olvidar añadir `Z00` en `silver/zonas` (rompería la relación `dim_zona` → `hecho_lectura`). |
| Funciones ventana (`Ej1-c`) | 1,25 pts | Olvidar `partitionBy("sensor_id")` en `lag`/media móvil (mezclaría días de sensores distintos); usar `rowsBetween(0, 6)` (mira al futuro) en vez de `rowsBetween(-6, 0)`. |
| `dim_fecha` continua (`Ej1-e`) + Ordenar por columna (`Ej2-a`) | 1,75 pts | Sacar `dim_fecha` solo con `dropDuplicates()` sobre hechos (si un día no hubiera lecturas, rompería `PREVIOUSMONTH`); ordenar `dia_semana` alfabéticamente en Power BI. |
| DAX `RANKX` y `% sobre total` (`Ej2-b`) | 1,00 pts | Omitir `ALL(...)` (todo sale `1` en el ranking y `100 %` en el porcentaje). |
| Hyperopt `hp.choice` anidado + export plano (`Ej3-b`, `Ej3-d`) | 1,50 pts | Leer `best["k"]` directamente sin `space_eval` cuando hay `hp.choice` anidado; exportar la columna `features` o `probability` (tipo `VectorUDT`) a Parquet para Power BI (Power BI no soporta `VectorUDT` de Spark). |
