# Solución — Examen Simulado 1 (Nivel Fácil): IBEX reducido

Esta carpeta contiene el **mini-proyecto MVC completo y ejecutable** correspondiente a las Partes A y C, más la guía paso a paso de la **Parte B (Power BI Desktop)**, las respuestas teóricas ("Comenta"), los criterios de corrección y los errores típicos.

---

## Ejecución del proyecto MVC (Partes A y C)

Desde esta misma carpeta (`examen/4_simulacros/antiguos_2h_con_mvc/soluciones/examen_1/`), con el entorno `aplicacion2026` activado:

```bash
python main.py
```

### Estructura del proyecto

- [main.py](main.py): punto de entrada; etiqueta cada ejercicio (`# EjX-y` + `print("EjX-y")`) y delega en el controlador.
- [src/config/spark_session.py](src/config/spark_session.py): crea la `SparkSession` con Delta Lake (`DeltaSparkSessionExtension` + `DeltaCatalog`).
- [src/config/paths.py](src/config/paths.py): rutas exclusivamente relativas mediante `pathlib.Path`.
- [src/models/delta_lake.py](src/models/delta_lake.py): operaciones genéricas Parquet/Delta (`convertToDelta`, `leer_delta`, `escribir_delta`, `borrar_filas`, `restaurar_version`, `exportar_parquet`).
- [src/models/ibex_data.py](src/models/ibex_data.py): ingesta con `StructType` y limpieza a silver.
- [src/models/gold_data.py](src/models/gold_data.py): construcción del modelo en estrella (`hecho_cotizacion`, `dim_empresa`, `dim_fecha`).
- [src/models/ml_kmeans.py](src/models/ml_kmeans.py): `Pipeline` (`VectorAssembler` → `StandardScaler` → `KMeans`), `ClusteringEvaluator`, Hyperopt, MLflow y Feature Store.
- [src/views/console_view.py](src/views/console_view.py): todas las salidas por consola y comentarios.
- [src/controllers/exam_controller.py](src/controllers/exam_controller.py): orquestación de cada ejercicio.

> [!WARNING]
> **Cuidado con MLflow 3.18+:** El backend de ficheros plano `file:///.../mlruns` que aparece en apuntes antiguos lanza `MlflowException` en MLflow 3.18 salvo que se configure `MLFLOW_ALLOW_FILE_STORE=true`. En esta solución se usa el backend local recomendado `sqlite:///mlruns/mlflow.db` con `artifact_location` apuntando a `mlruns/artifacts/`. Además, `mlflow.list_experiments()` fue reemplazado por `mlflow.search_experiments()`.

---

## Resultados verificados de referencia (Partes A y C)

| Ejercicio | Resultado esperado tras ejecutar `python main.py` |
|---|---|
| `Ej1-a` | `bronze/precios`: **978 filas** (esquema tipado) · `bronze/sentimiento`: **14.652 filas** (todas `string`). |
| `Ej1-b` | Ambas carpetas generan `_delta_log/00000000000000000000.json` con operación `CONVERT` (versión `0`). |
| `Ej1-c` | `precios`: 978 → **965 filas** (se eliminan 5 nulos en `Close` y 8 duplicados; se conservan los 6 nulos en `Volume`). `sentimiento`: **14.652 filas** (sectores normalizados de 48 variantes a 12). `empresas`: **5 filas** (`BBVA.MC`, `IBE.MC`, `ITX.MC`, `REP.MC`, `SAN.MC`). |
| `Ej1-d` | `gold/hecho_cotizacion`: **965 filas** · `gold/dim_empresa`: **5 filas** · `gold/dim_fecha`: **194 filas**. |
| `Ej1-e` | Export Parquet (`coalesce(1)`) en `data/export/gold/`: 965, 5 y 194 filas respectivamente. |
| `Ej1-f` | Tras `DELETE Ticker = 'REP.MC'`: 978 → **783 filas**. Lectura `versionAsOf=0`: **978 filas**. Tras `RESTORE`: **978 filas** (versión `2`). |
| `Ej3-a` | `KMeans (k=3, seed=42)` sobre `BBVA.MC` (190 sesiones sin nulo en `Volume`): **Silhouette = 0.8199**, reparto muy equilibrado (`0: 64`, `1: 64`, `2: 62`). |
| `Ej3-b` | Hyperopt (`max_evals=5`, `k ∈ [2, 6]`, dos seeds fijadas): **mejor `k = 3`** (Silhouette `0.8199`). |
| `Ej3-c` | Runs ordenadas de `kmeans_bbva_hyperopt`: `k=3` (`0.8199`) > `k=4` (`0.7578`) > `k=5` (`0.6744`). |
| `Ej3-d` | Feature Store `v1` reentrenado con `k=3`: Silhouette original `0.819874` vs reentrenado `0.819874` (`Idéntico: True`). |

---

## Solución de la Parte B — Power BI Desktop

### Ej2-a: Importación desde Parquet y modelo en estrella

1. **Conectar cada tabla** (`hecho_cotizacion`, `dim_empresa`, `dim_fecha`):
   - *Inicio* → *Obtener datos* → *Más…* → **Carpeta** → seleccionar `data/export/gold/hecho_cotizacion` → **Transformar datos** (no *Cargar*).
   - En el Editor de Power Query:
     1. Filtrar la columna `Extension` = `.parquet` (descarta `_SUCCESS` y `.crc`).
     2. Pulsar **Combinar archivos** (icono `⤓⤓` en la cabecera de `Content`) → *Aceptar*.
     3. Clic derecho en `Source.Name` → **Quitar**.
     4. Verificar tipos de datos:
        - `hecho_cotizacion`: `Date` (Fecha), `Ticker` y `Sector` (Texto), `Open/High/Low/Close/Sentimiento/Variacion_Intradia_Pct/Rango_Dia_Pct` (Número decimal), `Volume` (Número entero).
        - `dim_empresa`: `Ticker`, `Nombre`, `Sector` (Texto).
        - `dim_fecha`: `Date` (Fecha), `Anio/Trimestre/Mes/Dia_Semana_Num` (Número entero), `Dia_Semana` (Texto).
     5. Renombrar cada consulta en el panel izquierdo (`hecho_cotizacion`, `dim_empresa`, `dim_fecha`).
   - Repetir el proceso para las tres carpetas y pulsar **Cerrar y aplicar**.
2. **Vista Modelo (esquema en estrella):**
   - Arrastrar `dim_empresa[Ticker]` sobre `hecho_cotizacion[Ticker]`: cardinalidad **Uno a varios (`1:*`)**, dirección del filtro cruzado **Única** (de `dim_empresa` → `hecho_cotizacion`).
   - Arrastrar `dim_fecha[Date]` sobre `hecho_cotizacion[Date]`: cardinalidad **Uno a varios (`1:*`)**, dirección **Única** (de `dim_fecha` → `hecho_cotizacion`).
   - Opcionalmente, en *Herramientas de tabla* sobre `dim_fecha` → **Marcar como tabla de fechas** (`Date`), y ordenar `Dia_Semana` por `Dia_Semana_Num`.

### Ej2-b: Medidas DAX, columna calculada, tarjetas y segmentador

**Medidas DAX** (creadas en `hecho_cotizacion` con *Nueva medida*):

```dax
Empresas = DISTINCTCOUNT(hecho_cotizacion[Ticker])
```

```dax
Sesiones = DISTINCTCOUNT(hecho_cotizacion[Date])
```

```dax
Variación Intradía Media % = AVERAGE(hecho_cotizacion[Variacion_Intradia_Pct])
```

```dax
Sentimiento Medio = AVERAGE(hecho_cotizacion[Sentimiento])
```

**Columna calculada** (creada en `hecho_cotizacion` con *Nueva columna*):

```dax
Tipo_Sesion =
SWITCH(
    TRUE(),
    hecho_cotizacion[Variacion_Intradia_Pct] > 0.2, "Alcista",
    hecho_cotizacion[Variacion_Intradia_Pct] < -0.2, "Bajista",
    "Plana"
)
```

**Visuales de panorama y filtrado:**
- 3 visuales **Tarjeta**: `Empresas` (mostrará `5` sin filtros), `Variación Intradía Media %` (formato `0,00`), `Sentimiento Medio` (formato `0,00`).
- 1 visual **Segmentación de datos**: campo `dim_empresa[Ticker]` (recomendable estilo *Desplegable* o *Mosaico* para ocupar menos espacio).

### Ej2-c: Visualizaciones principales

1. **Gráfico de líneas:**
   - Eje X: `dim_fecha[Date]` (jerarquía continua, no categórica).
   - Eje Y: `hecho_cotizacion[Close]` cambiando la agregación de *Suma* a **Promedio** (o crear una medida `Close Medio = AVERAGE(hecho_cotizacion[Close])`).
2. **Gráfico de barras agrupadas:**
   - Eje Y: `dim_empresa[Sector]`.
   - Eje X: `[Variación Intradía Media %]`.
3. **Diagrama de dispersión:**
   - Valores: `hecho_cotizacion[Date]` (o sin resumir `Sentimiento` y `Variacion_Intradia_Pct` si se desea un punto por sesión).
   - Eje X: `hecho_cotizacion[Sentimiento]` (Promedio).
   - Eje Y: `[Variación Intradía Media %]`.
   - Leyenda: `dim_empresa[Ticker]`.

### Ej2-d: Justificación y qué debería observarse

- **Elección de visuales:**
  - *Líneas*: adecuado para series temporales continuas (`Close` a lo largo del tiempo), permite apreciar tendencia y volatilidad.
  - *Barras*: ideal para comparar una magnitud agregada entre categorías discretas (`Sector`), facilitando el ranking visual.
  - *Dispersión*: diseñado para evaluar si existe correlación, agrupaciones o atípicos entre dos variables numéricas (`Sentimiento` vs `Variacion_Intradia_Pct`).
- **Columna calculada vs Medida:** `Tipo_Sesion` se evalúa **fila a fila** al actualizar el modelo y ocupa memoria RAM (sirve para segmentar o usar en ejes/leyendas); las medidas (`Empresas`, `Sentimiento Medio`…) se evalúan **al vuelo** según el contexto de filtro activo en cada visual (segmentadores, ejes).
- **Al filtrar por `BBVA.MC`:** la tarjeta `Empresas` pasa a `1`, el precio `Close` se mueve en una banda estrecha alrededor de 11–12 € (sin confundirse con los ~48 € de Inditex), y en el diagrama de dispersión se aprecian tres bandas horizontales de variación intradía (sesiones planas, alcistas ~+2,5 % y bajistas ~-2,3 %) sin correlación lineal fuerte con el sentimiento diario del sector.

---

## Respuestas de referencia a los "Comenta" (Partes A y C)

- **Ej1-a (nulabilidad y CSV):** `Date`, `Ticker`, `Sector`, `Open`, `High`, `Low` y `Close` son obligatorios (`nullable=False` en el diseño conceptual) porque definen la clave y la cotización mínima de la sesión; `Volume` admite nulos porque puede haber sesiones sin volumen reportado o suspendidas. El CSV de sentimiento llega todo como `string` porque un CSV es texto plano sin metadatos de esquema.
- **Ej1-b (`_delta_log`):** Al ejecutar `convertToDelta` aparece la carpeta `_delta_log` con `00000000000000000000.json` (operación `CONVERT`). Es casi instantáneo porque solo registra los ficheros Parquet ya existentes y el esquema en el log de transacciones, sin reescribir datos.
- **Ej1-e (`coalesce(1)`):** Reduce el DataFrame a una sola partición para generar un único `.parquet` por carpeta, simplificando el conector *Carpeta* de Power BI. No conviene usarlo con tablas muy grandes porque concentra todos los datos en un único executor y puede causar `OutOfMemoryError`.
- **Ej3-a (`StandardScaler`):** KMeans mide distancias euclidianas. Sin escalar, `Volume` (orden de $10^7$) aplastaría por completo a `Close` ($\sim 11$) y `Rango_Dia_Pct` ($\sim 1\text{–}5$), agrupando casi únicamente por volumen.
- **Ej3-b (dos semillas):** `KMeans(seed=42)` fija la inicialización de los centroides (mismo `k` → mismo clustering). `rstate=np.random.default_rng(42)` en `fmin` fija la secuencia de valores de `k` que propone Hyperopt (TPE).
- **Ej3-d (Feature Store):** Persistir las features con una columna `version` explícita evita recalcular transformaciones que podrían cambiar en el código y, combinado con las semillas fijas, garantiza reproducibilidad exacta.

---

## Criterios de corrección y errores típicos

| Criterio | Peso | Errores típicos a evitar |
|---|---|---|
| Estructura MVC limpia + `spark_session.py` + rutas relativas | Requisito transversal | Meter toda la lógica en `main.py`, hardcodear rutas `C:\Users\...` o imprimir `df.show()` dentro del modelo en lugar de la vista. |
| Limpieza de `Volume` vs `Close` en silver (`Ej1-c`) | 1,25 pts | Hacer `df.dropna()` sin `subset`: elimina también las 6 filas donde solo `Volume` es nulo. |
| Cruce de sentimiento y modelo en estrella (`Ej1-d`) | 1,50 pts | Hacer `inner join` en vez de `left join` (perdería cotizaciones sin sentimiento) o no normalizar `Sector` antes de cruzar. |
| Power BI: conector Carpeta + filtro `.parquet` (`Ej2-a`) | 0,50 pts | No filtrar `Extension = ".parquet"` antes de combinar (falla al intentar leer `_SUCCESS` o `.crc`), o dejar `Close` como *Suma* en el gráfico de líneas. |
| `ClusteringEvaluator` sobre features escaladas (`Ej3-a`) | 1,00 pts | Pasar `featuresCol="raw_features"` en vez de la columna de salida de `StandardScaler`, o no negar `silhouette` en Hyperopt (`loss: +silhouette` minimiza en vez de maximizar!). |
