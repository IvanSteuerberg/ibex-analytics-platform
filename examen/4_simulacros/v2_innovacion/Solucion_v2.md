# Solución — Examen práctico tipo (v2)

El código está en [solucion/](solucion/): [config.py](solucion/config.py) tiene la sesión y las rutas, [modelo.py](solucion/modelo.py) las funciones y [main.py](solucion/main.py) los ejercicios. Las salidas de este documento son reales, de una ejecución del 24-11-2026.

```powershell
python examen/4_simulacros/v2_innovacion/generar_datos.py
```

```powershell
pip install mlflow hyperopt scikit-learn
```

```powershell
python examen/4_simulacros/v2_innovacion/solucion/main.py
```

El script tarda unos 3 minutos.

---

## Ej1 — StructType

```python
ESQUEMA = StructType([
    StructField("empresa_id", StringType(), False),
    StructField("nombre", StringType(), True),
    StructField("sector", StringType(), True),
    StructField("sede", StructType([StructField("pais", StringType(), True),
                                    StructField("ciudad", StringType(), True)]), True),
    StructField("fecha_alta", DateType(), True),
    StructField("anio", IntegerType(), False),
    StructField("ingresos", DoubleType(), True),
    StructField("inversion_innovacion", DoubleType(), True),
    StructField("empleados", IntegerType(), True),
    StructField("patentes", IntegerType(), True),
    StructField("tecnologias", ArrayType(StringType()), True),
])
df = (spark.read.schema(ESQUEMA).option("dateFormat", "dd/MM/yyyy")
      .option("mode", "FAILFAST").json(ruta))
```

Resultado: 918 filas. `sede` aparece como `struct`, `tecnologias` como `array<string>` y `fecha_alta` como `date`.

- **Objeto anidado:** se define como un `StructType` dentro del `StructField`. Una lista se define como `ArrayType(tipo)`.
- **Fecha en `dd/MM/yyyy`:** sin `option("dateFormat", …)` la columna sale toda `null` sin dar error. `FAILFAST` convierte ese fallo silencioso en una excepción.
- **`nullable=False`:** Spark lo trata como una pista y no lo comprueba al leer JSON. Por eso en el esquema impreso sale `nullable = true` en todas las columnas.
- **Para "ver" los datos en un CSV:** un CSV no admite `struct` ni `array`. Hay que aplanar `sede.pais`/`sede.ciudad` y hacer `concat_ws("|", "tecnologias")` antes de escribir (ver `exportar_csv_para_revisar`).

## Ej2 — Limpieza

- Duplicados eliminados: **18** (918 → 900 filas).
- Sectores distintos: **20 → 5**, usando `initcap(trim(sector))`.
- Filas por sector: Consumo 96, Energía 120, Industria 150, Salud 246, Tecnología 288.
- Nulos: 35 en `inversion_innovacion` y 21 en `patentes`.

Los nulos no se eliminan: borrar la fila haría perder ese año entero de la empresa. Los rellena el `Imputer` (con la mediana) dentro de la tubería del Ej6.

## Ej3 — Columna condicional

```python
inv = F.col("inversion_innovacion")
df.withColumn("inversion_innovacion_calculando",
              F.when(inv < 100, inv * 2).when(inv > 100, inv / 2).otherwise(inv))
```

| Caso | Filas | Ejemplo |
|---|---|---|
| < 100 (×2) | 533 | 92,91 → 185,82 |
| = 100 | 15 | 100 → 100 |
| > 100 (/2) | 317 | 102,8 → 51,4 |
| null | 35 | null → null |

**Trampa:** el enunciado no dice qué hacer con el valor exacto 100. Hay que decidirlo y justificarlo; aquí se deja igual con `otherwise`. Además, si se escribe `.otherwise(inv / 2)` en lugar de `.when(inv > 100, …)`, el 100 también se divide.

## Ej4 — Correlación

Con `VectorAssembler(..., handleInvalid="skip")` y `Correlation.corr(vec, "vec").head()[0].toArray()`:

|  | ingresos | inversión | empleados | patentes | intensidad | pat/1000 |
|---|---|---|---|---|---|---|
| ingresos | 1 | 0,71 | **0,89** | 0,66 | −0,77 | −0,41 |
| inversión | 0,71 | 1 | 0,59 | **0,90** | −0,42 | −0,17 |
| empleados | **0,89** | 0,59 | 1 | 0,60 | −0,79 | −0,44 |
| patentes | 0,66 | **0,90** | 0,60 | 1 | −0,46 | −0,12 |
| intensidad | −0,77 | −0,42 | −0,79 | −0,46 | 1 | 0,39 |
| pat/1000 | −0,41 | −0,17 | −0,44 | −0,12 | 0,39 | 1 |

- **Redundantes:** `ingresos` con `empleados` (0,89), porque ambas miden el tamaño, e `inversion_innovacion` con `patentes` (0,90).
- **Elegidas:**
  - Una de tamaño: `log10(ingresos)`. Se usa el logaritmo porque los ingresos van de 5 a 8.000 M€.
  - Una de esfuerzo innovador: `intensidad_id`.
  - Una de resultado: `patentes_mil_empleados`, que es la que menos se correlaciona con el resto.
- **Por qué ratios:** los valores absolutos de inversión y patentes dependen sobre todo del tamaño, y los ratios no.

**Trampa:** sin `handleInvalid="skip"`, el `VectorAssembler` falla en cuanto una fila tiene un nulo.

## Ej5 — Hyperopt: algoritmo y k

```python
space = {"algoritmo": hp.choice("algoritmo", ["kmeans", "gmm"]), "k": hp.quniform("k", 2, 8, 1)}
best = fmin(objetivo, space, algo=tpe.suggest, max_evals=15, trials=Trials(),
            rstate=np.random.default_rng(42))
algoritmo = ["kmeans", "gmm"][best["algoritmo"]]   # hp.choice devuelve el ÍNDICE
```

Resultado: **KMeans con k = 7**, silhouette 0,794.

| Algoritmo | k | Silhouette | Otra métrica |
|---|---|---|---|
| kmeans | 7 | 0,794 | coste 30,96 |
| kmeans | 3 | 0,759 | coste 106,35 |
| kmeans | 4 | 0,730 | coste 71,41 |
| kmeans | 6 | 0,721 | coste 45,98 |
| gmm | 2 | 0,620 | log-verosimilitud −228,2 |

Otra métrica: `model.summary.trainingCost` en KMeans (WSSSE: menor es mejor, pero siempre baja al subir k) y `model.summary.logLikelihood` en GaussianMixture.

**Trampas**
- `fmin` devuelve el **índice** de `hp.choice`, no el valor.
- **Rendimiento:** con las 200 particiones por defecto tras el `dropDuplicates`, cada intento tardaba unos 60 s. Con `spark.sql.shuffle.partitions = 8` bajó a 3,6 s. Con datos pequeños en local, conviene ponerlo en la sesión.

## Ej6 — Tubería completa

```python
Pipeline(stages=[SQLTransformer(derivadas), Imputer(median), VectorAssembler,
                 StandardScaler(withMean, withStd), KMeans(k=7, seed=1)])
```

La silhouette es 0,7939, igual que en el Ej5.

| Cluster | Empresas | Ingresos medios (M€) | Intensidad I+D | Patentes/1000 emp. | Sectores |
|---|---|---|---|---|---|
| 0 | 74 | 5.875 | 3,8 % | 5,4 | Energía, Industria, Tecnología (las grandes) |
| 2 | 26 | 453 | 28,1 % | 27,0 | Salud (biotecnológicas) |
| 3, 4, 6 | 19 / 13 / 11 | 36–45 | 37–62 % | 10–54 | Startups de Consumo, Salud y Tecnología |
| 1 | 6 | 224 | 39,1 % | 114,4 | Mezcla |
| 5 | **1** | 42 | 39,6 % | **230,8** | Una startup atípica |

El modelo guardado y recargado da las mismas predicciones.

**Interpretación (lo importante para la nota).** Los grupos claros son tres: las grandes empresas, las biotecnológicas medianas y las startups.

- **El k = 7 que elige la silhouette es engañoso:** separa en un cluster a una sola empresa atípica y parte las startups en tres grupos.
- **Las grandes no se separan:** las grandes tecnológicas (intensidad de ~7 %) y las industriales (~1,7 %) quedan juntas, porque esa diferencia es pequeña comparada con la de las startups (~50 %).
- **Qué propondrías:** limitar k (por ejemplo, de 3 a 5), exigir un tamaño mínimo de cluster o pasar `intensidad_id` a logaritmo.

**Trampas**
- El `SQLTransformer` (y cualquier etapa de Spark ML) necesita una SparkSession creada: no se puede crear como constante al importar el módulo.
- **No metas el sector con one-hot en las features.** Escalado, domina la distancia y los clusters salen igual a los sectores, con una silhouette de 0,91 que no aporta nada. Es mejor usarlo **después**, en el `crosstab`, para interpretar.

## Ej7 (opcional) — Delta

- Filas: 900 → 1.050.
- Historial: `1 MERGE`, con `insertadas = 150` y `actualizadas = 12`, sacadas de `operationMetrics`.
- Con el modelo recargado, las empresas de 2025 quedan repartidas casi igual que las de 2024.
- Los datos nuevos se limpian con la **misma** función `limpiar`. Si no, el MERGE falla por diferencias de esquema (`sede` frente a `pais`/`ciudad`).

## Ej8 (opcional) — DBSCAN

```python
X = np.array([v.toArray() for v in df_preparado.select("features").toPandas()["features"]])
DBSCAN(eps=0.5, min_samples=5).fit_predict(X)
```

Resultado: 4 clusters (71 / 12 / 25 / 19 empresas) y **23 empresas como ruido (−1)**.

A diferencia de KMeans, no hay que fijar k, y las empresas atípicas quedan como ruido en vez de forzarlas a un cluster, como pasaba con el cluster de una sola empresa. A cambio, depende mucho de `eps`. DBSCAN no está en Spark ML, así que hay que pasar los datos a pandas, lo que solo es viable con datos pequeños.
