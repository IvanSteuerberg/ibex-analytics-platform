# Las 16 preguntas de examen de la profesora

Original: [Preguntas_de_examen.pdf](../0_material_oficial/Preguntas_de_examen.pdf). Aquí están limpias, con los datos para practicarlas, una pista plegada y la solución.

## Cómo practicarlas

1. Una sola vez, crea los datos (desde la raíz del repo, con el entorno `aplicacion2026`):
   ```powershell
   python examen/2_preguntas_profe/preparar_datos.py
   ```
   Se crean en `datos/` dos ficheros **JSON Lines** (como en el examen: nada de CSV):

   | Fichero | Una fila por… | Campos |
   |---|---|---|
   | `cotizaciones.json` | empresa y día (19.152 filas, 36 empresas) | `Ticker`, `Fecha` (texto `dd/MM/yyyy`), `Sector`, `Open`, `High`, `Low`, `Close`, `Volume` |
   | `empresas.json` | empresa (36) | `Ticker`, `Nombre`, `Sector`, `Industria`, `MarketCap`, `Beta`, `DividendYield` |

2. Crea **tu propio** `.py` en una carpeta aparte (por ejemplo `examen/2_preguntas_profe/mio/ejercicios.py`) y resuelve cada ejercicio con su `# EjN` y `print("EjN")`. **Sin MVC**: un script plano con alguna función si te ayuda.
3. Usa solo la chuleta. Si te atascas más de 5 minutos, abre la pista. Si sigues atascado, mira la solución en [soluciones.py](soluciones.py), cierra el fichero y vuelve a escribirlo tú.
4. Compara tu salida con la de referencia (abajo, en cada ejercicio).

Solución completa y ejecutable:
```powershell
python examen/2_preguntas_profe/soluciones.py
```

---

## Bloque A — Tratamiento de datos con Spark (Ej1–Ej9)

### Ej1 · StructType
Define un `StructType` de forma que se carguen los datos con el tipo correcto en todas sus columnas y carga el fichero con él. Muestra el esquema y 5 filas.

<details><summary>Pista</summary>

`StructType([StructField("nombre", Tipo(), True), ...])`. Tipos: `StringType`, `DateType`, `DoubleType`, `LongType`. Se carga con `spark.read.schema(esquema).json(ruta)`. La fecha no está en formato ISO: hace falta `.option("dateFormat", "dd/MM/yyyy")`. **Ojo**: si el formato no encaja, Spark no da error, pone `NULL`. Comprueba siempre con `filter(col.isNull()).count()`.
</details>

Referencia: `Fecha: date`, `Volume: long`, 0 fechas nulas.

### Ej2 · Delta: borrar y ver el historial
Guarda los datos del ejercicio anterior en una tabla Delta. Después, el organismo regulador publica una resolución que retira del mercado continuo las sesiones en las que una acción cerró por debajo de 1 (*penny stocks*): elimínalas de la tabla y muestra cuántas filas había antes y cuántas quedan. Muestra el historial de la tabla Delta.

<details><summary>Pista</summary>

`df.write.format("delta").mode("overwrite").save(ruta)` → `DeltaTable.forPath(spark, ruta)` → `.delete(F.col("Close") < 1)` → `.history().show()`. Para contar, vuelve a leer la tabla con `spark.read.format("delta").load(ruta).count()` antes y después.
</details>

Referencia: 19.152 antes y 19.152 después (en el IBEX ninguna acción ha cerrado por debajo de 1 €; el mínimo es Unicaja, 1,06). Para ver que el `delete` funciona, prueba con `Close < 2`. El historial debe mostrar `WRITE` (versión 0) y `DELETE` (versión 1) cuando sí se borra algo.

### Ej3 · Columna condicional
Calcula una columna nueva denominada `Close_ajustado` que aumente el precio de cierre un 10 % cuando el volumen sea inferior a 100.000 (baja liquidez) y lo reduzca un 5 % cuando sea superior a 10.000.000 (alta liquidez). En el resto de casos, el precio no cambia. Muestra 10 filas con `Volume`, `Close` y la columna nueva.

<details><summary>Pista</summary>

`F.when(cond1, valor1).when(cond2, valor2).otherwise(valor3)`. Es el mismo patrón que el de `inversion_innovacion_calculando` de las notas de examen.
</details>

Referencia: 839 filas con +10 %, 1.951 con −5 % y 16.362 sin cambio.

### Ej4 · Agregación por grupo con alias
Muestra para cada ticker el precio medio (alias `media`), el máximo (alias `maximo`) y el mínimo (alias `minimo`) de la columna `Close`.

<details><summary>Pista</summary>

`groupBy("Ticker").agg(F.avg(...).alias(...), F.max(...)..., F.min(...)...)`.
</details>

Referencia: BBVA.MC → media 16,59 · máximo 25,41 · mínimo 8,79.

### Ej5 · Variación respecto al día anterior
Añade una columna que calcule la variación del precio respecto al día anterior. Si su valor absoluto supera 300, la columna muestra el valor y, en caso contrario, un guion (`"-"`).

<details><summary>Pista</summary>

"Día anterior" = función de ventana: `Window.partitionBy("Ticker").orderBy("Fecha")` y `F.lag("Close").over(ventana)`. **Particiona por empresa**: si no, el primer día de BBVA se restaría con el último de otra empresa. Como la columna mezcla números y `"-"`, tiene que ser `string` (`.cast("string")`).
</details>

Referencia: con precios de 1 a 300 € todas las filas salen `"-"`. Prueba con umbral 1 para ver valores.

### Ej6 · Mes de la fecha
Añade una columna que indique en qué mes estamos utilizando la fecha.

<details><summary>Pista</summary>

`F.month("Fecha")` da el número; `F.date_format("Fecha", "MMMM")` da el nombre. Variante del Ej8 de la P3: `F.date_format("Fecha", "yyyy-MM")` para agrupar por año y mes.
</details>

### Ej7 · Resumen por sector
Escribe el código necesario en PySpark para obtener un nuevo DataFrame llamado `resumen_sectores` que muestre, para cada sector, la media de las ventas y el número de empresas registradas.

> En nuestros datos no hay ventas: usa `MarketCap` de `empresas.json` en su lugar.

<details><summary>Pista</summary>

`groupBy("Sector").agg(F.avg(...), F.countDistinct("Ticker"))`. Las notas de examen mencionan también **cuartiles**: `F.percentile_approx("col", [0.25, 0.5, 0.75])`.
</details>

Referencia: Financial Services tiene 7 empresas; Utilities 7; Industrials 7.

### Ej8 · Filtrar y ordenar
Dado un DataFrame de Spark llamado `datos`, que contiene las columnas `Ticker`, `Fecha`, `Open` y `Close`, escribe el código necesario para obtener únicamente las cotizaciones de BBVA y ordenarlas por fecha de más reciente a más antigua.

<details><summary>Pista</summary>

`filter(F.col("Ticker") == "BBVA.MC").orderBy(F.col("Fecha").desc())`. Mira antes cómo se llama el ticker en los datos (`BBVA` o `BBVA.MC`) con un `select("Ticker").distinct().show()`.
</details>

Referencia: primera fila 30/10/2026, cierre 21,06.

### Ej9 · Rentabilidad diaria, top 5 y bottom 5
Añade la columna `rentabilidad = (cierre − cierre del día anterior) / cierre del día anterior × 100`, ordenando por fecha. Muestra los 5 días de mayor subida y los 5 de mayor bajada.

<details><summary>Pista</summary>

La misma ventana que en el Ej5. Quita los nulos (primer día de cada empresa) antes de ordenar: en orden ascendente los `NULL` salen primero.
</details>

Referencia: mayor subida IDR.MC el 26/02/2026 (+21,26 %); mayor bajada ROVI.MC el 07/02/2025 (−16,29 %).

---

## Bloque B — Power BI (Ej10–Ej12)

Datos: la gold exportada en Parquet, en `data/export/gold/` (en la raíz del repo). Pasos de carga, de tus notas de la P1:

1. **Obtener datos → Carpeta** → elige `data/export/gold/hecho_cotizacion`.
2. **Transformar datos** → filtra la columna **Extension** para dejar solo `.parquet` (fuera `_SUCCESS` y `.crc`).
3. En **Content**, botón **Combinar archivos**.
4. Quita la columna de origen (`Source.Name`).
5. Repite con `dim_empresa` (36 empresas). Hechos ≈ 19.000 filas.
6. En la vista de **Modelo**, relación `dim_empresa[Ticker]` 1 → * `hecho_cotizacion[Ticker]`.

### Ej10 · Gráfico de líneas
Un gráfico de líneas que muestre la evolución temporal del precio de cierre (`Close`) de las empresas.

<details><summary>Solución</summary>

Visual **Gráfico de líneas** → Eje X: `Date` (quita la jerarquía de fecha para ver días: clic en la flecha del campo → `Date`) · Eje Y: `Close` (resumen: **Promedio**, no Suma) · Leyenda: `Ticker` o `Nombre`. Con 36 líneas no se ve nada: combínalo con el segmentador del Ej12.
</details>

### Ej11 · Gráfico de barras
Un gráfico de barras que compare una magnitud entre empresas (por ejemplo, el volumen medio negociado o el último precio de cierre de cada compañía).

<details><summary>Solución</summary>

- **Volumen medio**: **Gráfico de barras agrupadas** → Eje Y: `Ticker` · Eje X: `Volume` con resumen **Promedio**. Ordena por el valor (… → Ordenar por).
- **Último cierre**: necesita una medida DAX:
  ```DAX
  Ultimo Cierre =
  VAR UltimaFecha = MAX ( hecho_cotizacion[Date] )
  RETURN CALCULATE ( AVERAGE ( hecho_cotizacion[Close] ), hecho_cotizacion[Date] = UltimaFecha )
  ```
  Eje Y: `Ticker` · Eje X: `[Ultimo Cierre]`.
</details>

### Ej12 · Segmentadores
Añade un segmentador que permita filtrar el informe de forma interactiva por empresa (`Ticker`) y otro por rango de fechas.

<details><summary>Solución</summary>

- Visual **Segmentación de datos** → campo `dim_empresa[Ticker]` (o `Nombre`). En formato → Configuración de segmentación → Selección: **multiselección con Ctrl** o **Mostrar "Seleccionar todo"**.
- Otra **Segmentación de datos** → campo `Date` → estilo **Entre** (sale un control deslizante con fecha inicial y final).
- Si un visual no responde, revisa **Formato → Editar interacciones**.
</details>

Más Power BI: [../3_repaso_por_tema/02_powerbi_gold.md](../3_repaso_por_tema/02_powerbi_gold.md).

---

## Bloque C — No supervisado y MLOps (Ej13–Ej16)

Antes de esto, lee [../1_p3_explicada/P3_explicada.md](../1_p3_explicada/P3_explicada.md).

### Ej13 · KMeans frente a GaussianMixture
Para k = 2 y dos variables cualesquiera, entrena un modelo KMeans y otro GaussianMixture. Compara ambos resultados.

<details><summary>Pista</summary>

Elige dos variables con sentido (por ejemplo `Retorno = (Close−Open)/Open` y `Rango = (High−Low)/Open`). VectorAssembler → StandardScaler → KMeans(k=2, seed) y lo mismo con GaussianMixture(k=2, seed). Compara: **silhouette** (`ClusteringEvaluator`), **tamaño de cada cluster** (`groupBy("prediction").count()`), **media de cada variable por cluster** y, en GMM, los **pesos** (`modelo.stages[-1].weights`). Para ver si coinciden: `crosstab`.
</details>

Referencia (Retorno y Rango sobre las 19.152 filas): silhouette KMeans 0,697 · GMM 0,723. KMeans: 16.506 / 2.646 filas (el pequeño son caídas fuertes). GMM: 16.415 / 2.737, pesos 0,834 / 0,166 (el pequeño son días de rango alto).

### Ej14 · Pipeline
Construye un Pipeline de Spark que encadene un VectorAssembler y un KMeans.

<details><summary>Pista</summary>

`Pipeline(stages=[assembler, kmeans])` → `.fit(df)` devuelve un `PipelineModel` → `.transform(df)` añade `prediction`. Los centros: `modelo.stages[-1].clusterCenters()`.
</details>

Referencia (BBVA, Open y Close, k=3, seed 42): 214 / 202 / 116 días; centros ≈ 11,4 €, 18,2 € y 23,2 €.

### Ej15 · Hyperopt
Para el ejercicio anterior, implementa una búsqueda automática de hiperparámetros con Hyperopt para encontrar el mejor número de clusters k.

<details><summary>Pista</summary>

Cuatro piezas: `espacio = {"k": hp.quniform("k", 2, 8, 1)}` · `def objetivo(params)` que entrena con `int(params["k"])`, calcula la silhouette y devuelve `{"loss": -sil, "status": STATUS_OK}` · `fmin(fn, space, algo=tpe.suggest, max_evals=10, trials=Trials(), rstate=np.random.default_rng(42))`. Mete un `with mlflow.start_run():` dentro del objetivo con `log_param` y `log_metric`: lo necesitas para el Ej16.
</details>

Referencia: mejor k = 6 (silhouette 0,820).

### Ej16 · Recuperar las runs
Recupera todas las runs del experimento, ordénalas por la métrica y muestra el id de cada run, sus parámetros y el valor de la métrica.

<details><summary>Pista</summary>

`mlflow.get_experiment_by_name(nombre).experiment_id` → `mlflow.search_runs(experiment_ids=[id])` (devuelve un DataFrame de **pandas**) → `.sort_values("metrics.silhouette", ascending=False)` → `for _, r in runs.iterrows(): print(r["run_id"], r["params.k"], r["metrics.silhouette"])`.
</details>

Referencia: 10 runs; varias repiten k (Hyperopt puede proponer el mismo valor más de una vez y cada intento es una run nueva). Primera: k = 6, silhouette 0,8201.
