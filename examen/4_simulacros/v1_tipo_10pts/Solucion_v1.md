# Solución — Examen práctico tipo (v1)

El código completo está en [examen/4_simulacros/v1_tipo_10pts/solucion/](solucion/), con un fichero por bloque. Todas las salidas de este documento son **reales** y se obtuvieron ejecutando ese código sobre la gold del repo el 24-11-2026: 36 empresas y 532 sesiones, del 01-10-2024 al 30-10-2026.

## Cómo ejecutarlo

Desde la raíz del repo, con el entorno `aplicacion2026`:

```powershell
python examen/4_simulacros/v1_tipo_10pts/solucion/bloque1_spark.py
```

```powershell
python examen/4_simulacros/v1_tipo_10pts/solucion/bloque2_delta.py
```

```powershell
python examen/4_simulacros/v1_tipo_10pts/solucion/bloque3_comprobaciones.py
```

```powershell
pip install mlflow hyperopt
```

```powershell
python examen/4_simulacros/v1_tipo_10pts/solucion/bloque4_mlops.py
```

[comun.py](solucion/comun.py) contiene la sesión de Spark con Delta y todas las rutas. Cada bloque se puede ejecutar varias veces.

---

## Bloque 1 — Spark básico ([bloque1_spark.py](solucion/bloque1_spark.py))

| Ej | Clave de la solución | Salida esperada |
|---|---|---|
| 1-a | `select(...)`, `withColumnRenamed("Date","Fecha")`, `regexp_replace(col("Ticker"), r"\.MC$", "")` | `ACS, 2024-10-01, 41.58, …` |
| 1-b | Un solo `agg` con `count`, `countDistinct`, `min`, `max` + `.collect()[0]` | `Filas: 19152 \| Empresas: 36 \| Periodo: 2024-10-01 -> 2026-10-30 \| Días: 532`; Volume nulo: 0 |
| 1-c | `filter(year("Fecha") == 2025)` **antes** del `groupBy("Ticker").agg(...)`, después `orderBy(desc("Media"))` y `.explain()` | ANA 149.79 / AMS 68.99 / ACS 61.77 / ROVI 56.70 / ITX 47.58 |
| 1-d | `when(var > 1, "Alcista").when(var < -1, "Bajista").otherwise("Lateral")` | BBVA: Alcista 151, Bajista 106, Lateral 275 |
| 1-e | `Window.partitionBy("Ticker").orderBy("Fecha")` + `lag("Close")` | IDR 2026-02-26 +21,26 %; ENG 2026-03-27 +16,96 %; SLR 2025-11-17 +15,72 %; GRF 2025-02-27 +14,32 %; MTS 2025-02-06 +13,21 % |
| 1-f | `approxQuantile("Close", [0.25, 0.5, 0.75], 0.01)` + `when` encadenado | Cortes: 6,320 / 8,610 / 10,580. Días: 133 / 128 / 135 / 136 |

**Respuesta del Ej1-c (shuffle).** Sí hay shuffle: el plan tiene `Exchange hashpartitioning(Ticker)` por el `groupBy` y `Exchange rangepartitioning` por el `orderBy`. Antes del primer `Exchange` aparece `partial_avg/max/min`: cada partición agrega en local y solo viajan los resultados parciales. El filtro de 2025 se aplica en el `FileScan` (`DataFilters`), así que se envían menos filas por la red.

**Respuesta del Ej1-e.** Sin `partitionBy("Ticker")`, el `lag` compara la primera sesión de una empresa con la última de la anterior y aparecen "variaciones" falsas enormes. Además, Spark lleva todos los datos a una sola partición.

**Errores típicos**
- No escapar el punto: con `".MC"`, el `.` es un comodín de la expresión regular. Hay que usar `r"\.MC$"`.
- Hacer `df = df.show()`. `show()` devuelve `None`, así que se pierde el DataFrame.
- Usar `show()` para imprimir un número. Para valores sueltos se usa `print`.

---

## Bloque 2 — Delta ([bloque2_delta.py](solucion/bloque2_delta.py))

| Ej | Clave de la solución | Salida esperada |
|---|---|---|
| 2-a | `filter(Date <= "2026-09-30")`, `write.format("delta").mode("overwrite")` y `history(1).select("version").collect()[0][0]` | 18.360 filas, versión 0 |
| 2-b | `DeltaTable.forPath(...).alias("d").merge(nuevos.alias("n"), "d.Ticker = n.Ticker AND d.Date = n.Date").whenNotMatchedInsertAll().execute()` | 18.360 → 19.152 (+792 = 36 empresas × 22 sesiones de octubre). El 2.º MERGE deja 19.152 |
| 2-c | `.delete("Ticker = 'UNI.MC'")` | 532 → 0 |
| 2-d | `history()`, `option("versionAsOf", v)` y `restoreToVersion(v)` | Historial: 0 WRITE, 1 MERGE, 2 DELETE. Actual 18.620 frente a 19.152 en la v1. Tras RESTORE hay 19.152 filas y la versión actual pasa a ser la **3** |
| 2-e | `initcap(trim(Sector))`, `to_date`, `regexp_replace(",", ".")` + `cast("double")`, `dropna`, `dropDuplicates(["Fecha","Sector"])` y `join(..., how="left_anti")` | Esquema: las 3 columnas son `string`. Sectores: 48 → 12. Filas: 14.652 → 14.652. Sin empresas: **Crypto** |
| 2-f | `append` dentro de un `try/except AnalysisException` y después `option("mergeSchema","true")` | Primero se rechaza y después se acepta. Las 19.152 filas antiguas quedan con `Rango = null` y las 36 del último día quedan duplicadas |

**Respuesta del Ej2-b.** El segundo MERGE no inserta nada, porque todas las claves `(Ticker, Date)` ya existen: la carga es **idempotente**. Además, Delta no crea ninguna versión nueva para ese MERGE vacío: el historial pasa directamente de 1 MERGE a 2 DELETE.

**Respuesta del Ej2-d.** `versionAsOf` solo **lee** una versión antigua y no cambia la tabla. `restoreToVersion` crea un commit nuevo (operación RESTORE) cuyo contenido es el de la versión indicada. El historial no se borra.

**Respuesta del Ej2-e.** Lo sucio del CSV son los nombres de sector: `ENERGY`, `energy` y `  Energy ` cuentan como sectores distintos, por eso salen 48 en vez de 12. Este fichero no tiene comas decimales, nulos ni duplicados, así que el número de filas no cambia. Aun así, la limpieza debe incluir esos pasos porque el enunciado no garantiza que no los haya. Crypto no cruza con ninguna empresa porque no hay ninguna criptomoneda en el IBEX.

**Errores típicos**
- **Evaluación perezosa (Ej2-f).** Si cuentas `con_rango` después del append, Spark vuelve a leer la tabla y cuenta también las filas recién añadidas (salen 72 en vez de 36). Hay que contar antes de escribir.
- **Reejecutar con overwrite** cuando la tabla ya tiene `Rango` (de una ejecución anterior del Ej2-f) falla por el esquema. Se arregla con `option("overwriteSchema", "true")`.
- `convertToDelta(spark, "parquet.`ruta`")` lleva comillas invertidas (*backticks*) alrededor de la ruta.

---

## Bloque 3 — Power BI

Valores de referencia calculados con Spark: [bloque3_comprobaciones.py](solucion/bloque3_comprobaciones.py).

**Ej3-a.** Pasos: *Obtener datos → Más… → Carpeta → `data/export/gold/hecho_cotizacion` → Transformar datos*. Después, filtrar `Extension` = `.parquet`, combinar archivos con el icono ⤓⤓ de `Content`, quitar `Source.Name`, revisar los tipos (`Date` como fecha, `Volume` como entero) y renombrar la consulta. Se repite con `dim_empresa` y `dim_fecha`, y al final *Cerrar y aplicar*.

Relaciones (vista *Modelo*):
- `dim_empresa[Ticker]` **1 → \*** `hecho_cotizacion[Ticker]`, con filtro en una sola dirección (de la dimensión al hecho).
- `dim_fecha[Date]` **1 → \*** `hecho_cotizacion[Date]`, con filtro en una sola dirección.

Es un modelo en estrella: el hecho está en el centro y cada dimensión se une a él por su clave. Los ejes y filtros salen de las dimensiones.

**Ej3-b.** Medidas:

```DAX
Num Empresas = DISTINCTCOUNT(hecho_cotizacion[Ticker])
Retorno Medio % = AVERAGE(hecho_cotizacion[Retorno_Diario_Pct])
Volatilidad % = STDEV.P(hecho_cotizacion[Retorno_Diario_Pct])
```

Sin filtros, las tarjetas deben mostrar **36**, **0,10** y **1,76**.

**Ej3-c.** Columna calculada:

```DAX
Tipo_Dia = SWITCH(TRUE(),
    hecho_cotizacion[Variacion_Intradia_Pct] > 1, "Alcista",
    hecho_cotizacion[Variacion_Intradia_Pct] < -1, "Bajista",
    "Lateral")
```

Resultado: Alcista 4.155, Bajista 3.834, Lateral 11.163.

Conviene una columna calculada porque el valor es una **etiqueta por fila** que se quiere usar como eje o filtro, y una medida no se puede poner en un eje. Una medida se recalcula según el contexto del visual y sirve para agregados.

**Ej3-d.**

| Visual | Tipo de gráfico y motivo | Configuración | Qué debe salir |
|---|---|---|---|
| Retorno por sector | Barras: comparan categorías | Eje: `dim_empresa[Sector]`; valor: `[Retorno Medio %]` | Primero Energy (0,22) y Financial Services (0,18); al final Real Estate (−0,01) y Communication Services (−0,01) |
| Sentimiento frente a retorno | Dispersión: relaciona dos variables numéricas | Valores/detalles: `Ticker`; X: promedio de `Sentimiento`; Y: `[Retorno Medio %]` | Las empresas del mismo sector salen en la misma X, porque el sentimiento es **por sector**. La correlación entre medias es 0,52, pero la correlación diaria es solo **0,012** |
| Evolución del cierre | Línea (serie temporal) + segmentador | Eje: `dim_fecha[Date]`; valor: promedio de `Close`; segmentador `dim_empresa[Ticker]` con selección única | Tendencia de la empresa seleccionada |

Comentario esperado: la relación entre sentimiento y retorno que se ve "por empresa" es en realidad un efecto del sector y no se sostiene día a día. Hay que tener cuidado con las conclusiones basadas en medias.

**Ej3-e.** Pasos: clic derecho en `Retorno_Diario_Pct` → *Nuevo grupo* → *Discretizar* → tamaño del bin 0,5. En un gráfico de columnas, el grupo va en el eje y el recuento en los valores. Forma esperada: los valores se concentran cerca de 0 (la media es 0,10 % y la desviación típica 1,76 %), con pocos días extremos en las colas; la mayor subida es del +21 %. Comenta si es simétrica y si las colas son más largas que las de una normal.

---

## Bloque 4 — MLOps ([bloque4_mlops.py](solucion/bloque4_mlops.py))

| Ej | Clave de la solución | Salida esperada |
|---|---|---|
| 4-a | `withColumn("version", lit(1))` + escritura Delta con `replaceWhere "version = 1"`; lectura con `filter(version == 1)` | **531** filas. La primera sesión no tiene `Retorno_Diario_Pct` (no hay día anterior), así que se elimina con `dropna`: `VectorAssembler` falla con nulos |
| 4-b | `Pipeline([VectorAssembler, StandardScaler(withMean, withStd), KMeans(k=3, seed=1)])` dentro de `with mlflow.start_run()` + `log_param` / `log_metric` + `ClusteringEvaluator` | silhouette = **0,5297** |
| 4-c | `hp.quniform("k", 2, 8, 1)`, `int(params["k"])`, `loss = -silhouette`, `fmin(..., max_evals=6, rstate=np.random.default_rng(42))` | k = **3** |
| 4-d | `mlflow.get_experiment_by_name` → `search_runs` → `sort_values("metrics.silhouette", ascending=False)` → `iterrows()` | k=3: 0,5297 / k=5: 0,5113 / k=4: 0,5091 / k=7: 0,5079 |
| 4-e | Recuperar la v1 y entrenar dos veces | 0,529673 y 0,529673. `¿Iguales? True` |

**Interpretación de los clusters (Ej4-b).**

| Cluster | Días | Var. intradía | Rango | Retorno | Lectura |
|---|---|---|---|---|---|
| 0 | 320 | −0,14 | 1,83 | −0,31 | Días tranquilos o laterales |
| 1 | 158 | +1,80 | 2,68 | +2,28 | Días alcistas |
| 2 | 53 | −2,31 | 4,52 | −3,02 | Días bajistas y muy volátiles |

El `StandardScaler` hace falta porque KMeans usa distancias: sin escalar, la feature con más varianza dominaría la distancia. Aquí las tres van en %, pero con varianzas distintas. Con `Volume` sería imprescindible.

**Las dos semillas (Ej4-c).**
- `KMeans(seed=1)` fija la inicialización de los centroides: el mismo `k` da siempre el mismo modelo.
- `fmin(rstate=np.random.default_rng(42))` fija **qué** valores de `k` propone TPE: la búsqueda se repite igual.

Con 6 evaluaciones, TPE repitió `k` (probó 4 y 7 dos veces cada uno) y no probó 2, 6 ni 8. Si el enunciado pide "al menos 5 valores", hay que subir `max_evals` o usar `hp.choice` con la lista de valores.

**Errores típicos**
- **MLflow 3.x rechaza `file:///…/mlruns`**: lanza `MlflowException: The filesystem tracking backend … is in maintenance mode`. La solución es poner `os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"` **antes** de `set_experiment`, o usar `sqlite:///mlflow.db`, que necesita el paquete `mlflow` completo y no `mlflow-skinny`. **Apúntalo en la chuleta.**
- `hp.quniform` devuelve un float: sin `int()`, `KMeans(k=3.0)` falla.
- Hyperopt minimiza: si devuelves `+silhouette`, elige el peor `k`.
- Si `ClusteringEvaluator` no recibe `featuresCol` = la salida del scaler, evalúa sobre otra columna.
- Las runs se **acumulan** entre ejecuciones: en el Ej4-d aparecen también las de ejecuciones anteriores. Se puede borrar `examen/salida/mlruns` o filtrar por fecha.

---

## Pendiente para la v2

- La P3 solo tiene publicada la Clase 1 (KMeans). Cuando salgan las clases 2 y 3, añadir DBSCAN, Gaussian Mixture y la exportación de clusters a Power BI.
- Ajustar el formato, los tiempos y las puntuaciones al modelo de examen real cuando lo tengas.
