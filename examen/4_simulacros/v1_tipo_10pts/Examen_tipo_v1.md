# Examen práctico tipo — Minería de Datos (v1)

**Duración orientativa:** 75 min para los apartados obligatorios (los opcionales suben nota o sirven de repaso).
**Material permitido:** la hoja de métodos (chuleta) y la documentación oficial de Spark / Delta / MLflow / Hyperopt. Sin IA.
**Puntuación:** 10 puntos. Cada bloque es **independiente**: parte de los datos que se indican y no necesita el resultado de otro bloque. Se puede practicar suelto.

| Bloque | Práctica | Puntos | Tiempo |
|---|---|---|---|
| 1. Operaciones básicas con Spark | P0 | 2,5 | 15 min |
| 2. Data lake con Delta y limpieza | P1 | 2,5 | 20 min |
| 3. Visualización con Power BI | P2 | 2 | 15 min |
| 4. No supervisado y MLOps | P3 | 3 | 25 min |

## Normas (las de las prácticas)

- Proyecto en PySpark, con rutas **relativas** y la sesión de Spark en un módulo aparte. La lógica va en funciones reutilizables (modelo) y cada ejercicio se limita a llamarlas.
- Antes de cada apartado: comentario y `print` con su número (`# Ej1-a` / `print("Ej1-a")`).
- Cuando se pida **"muestra"**, imprime solo lo que se pide. Las respuestas teóricas se imprimen con `print`.
- Escribe las salidas del examen en `examen/salida/`, nunca en el lake de las prácticas.

## Datos de partida

Son los de las prácticas:

| Ruta | Formato | Contenido |
|---|---|---|
| `data/export/gold/hecho_cotizacion` | Parquet | Una fila por empresa y día: `Sector, Date, Ticker, Open, High, Low, Close, Adj_Close, Volume, Dividends, Stock_Splits, Sentimiento, Rango_Dia_Pct, Variacion_Intradia_Pct, Retorno_Diario_Pct` |
| `data/export/gold/dim_empresa` | Parquet | Una fila por empresa: `Ticker, Nombre, Sector, Industria, Pais, MarketCap, Beta, DividendYield, RecomendacionMedia` |
| `data/export/gold/dim_fecha` | Parquet | Una fila por día: `Date, Anio, Trimestre, Mes, Dia_Semana, Dia_Semana_Num` |
| `data/raw/sentimiento_ibex.csv` | CSV `;` | Sentimiento diario por sector, sin limpiar: `Fecha;Sector;Sentimiento` |

---

## Bloque 1 — Operaciones básicas con Spark (2,5 puntos)

Entrada: `data/export/gold/hecho_cotizacion`.

- **Ej1-a (0,5).** Carga los datos y muestra el esquema. Quédate solo con `Ticker, Date, Open, High, Low, Close, Volume`, renombra `Date` a `Fecha` y elimina el sufijo `.MC` de los valores de `Ticker` (`BBVA.MC` → `BBVA`). Muestra 5 filas.
- **Ej1-b (0,5).** Muestra, en una sola línea: el número de filas, el número de empresas distintas, la fecha inicial y final, y el número de días con datos. Muestra también cuántas filas tienen `Volume` nulo.
- **Ej1-c (0,5).** Para cada empresa y **solo en 2025**, calcula la media, el máximo y el mínimo del cierre (redondeados a 2 decimales) y ordénalas de mayor a menor media. Muestra las 5 primeras. Muestra después el plan físico de esa consulta y explica en un `print` si hay *shuffle* y por qué.
- **Ej1-d (0,5).** Crea la columna `Tipo_Dia`: `"Alcista"` si el cierre supera a la apertura en más de un 1 %, `"Bajista"` si queda más de un 1 % por debajo y `"Lateral"` en el resto de casos. Muestra cuántos días de cada tipo tiene BBVA.
- **Ej1-e (0,5).** Calcula `Variacion_Pct`, la variación porcentual del cierre respecto a la sesión anterior **de la misma empresa**. Muestra las 5 mayores subidas de todo el periodo (`Ticker, Fecha, cierre anterior, cierre, Variacion_Pct`). Explica en un `print` qué pasaría si la ventana no distinguiera entre empresas.
- **Ej1-f (opcional).** Calcula los cuartiles del cierre de SAN y añade a sus filas la columna `Cuartil_SAN` con `q1`, `q2`, `q3` o `q4`. Muestra los tres cortes y cuántos días cae en cada cuartil.

## Bloque 2 — Data lake con Delta y limpieza (2,5 puntos)

Entradas: `hecho_cotizacion`, `dim_empresa` y `sentimiento_ibex.csv`. Salidas: `examen/salida/lake/precios` y `examen/salida/lake/sentimiento`.

- **Ej2-a (0,4).** Escribe en Delta, en `examen/salida/lake/precios`, las columnas `Ticker, Date, Open, High, Low, Close, Volume` **hasta el 30-09-2026 incluido**. Muestra cuántas filas se han escrito y la versión actual de la tabla.
- **Ej2-b (0,6).** Simula la llegada de datos nuevos: haz un MERGE con **todos** los precios de `hecho_cotizacion`, usando como clave la empresa y el día, que inserte solo lo que no exista. Muestra las filas antes y después. Ejecuta el MERGE una segunda vez y explica qué pasa y por qué.
- **Ej2-c (0,3).** Borra de la tabla todas las filas de Unicaja (`UNI.MC`). Muestra cuántas filas suyas hay antes y después.
- **Ej2-d (0,6).** Muestra el historial de la tabla (versión y operación). Lee la versión anterior al borrado y compara su número de filas con el actual. Deja después la tabla **realmente** como estaba antes del borrado y comprueba el número de filas. Explica en un `print` la diferencia entre las dos operaciones.
- **Ej2-e (0,6).** Carga `sentimiento_ibex.csv` y muestra su esquema. Limpia los datos (nombres de sector, tipos, nulos y duplicados) y guárdalos en Delta en `examen/salida/lake/sentimiento`. Muestra cuántos sectores distintos hay antes y después de limpiar. Con un *anti-join*, muestra los sectores que tienen sentimiento pero ninguna empresa en `dim_empresa`.
- **Ej2-f (opcional).** Añade a las filas del último día la columna `Rango = High − Low` e intenta añadirlas a la tabla de precios. Muestra qué ocurre. Repite la escritura de forma que Delta la acepte y explica qué valor toman las filas antiguas en la columna nueva y qué problema tiene haber usado `append`.

## Bloque 3 — Visualización con Power BI (2 puntos)

Entrada: la gold exportada (`data/export/gold`). Entrega el `.pbix` y, en un PDF breve, las capturas y la justificación de cada gráfico (una línea por gráfico).

- **Ej3-a (0,5).** Importa `hecho_cotizacion`, `dim_empresa` y `dim_fecha` con el conector *Carpeta* (una consulta por tabla). Deja solo los `.parquet`, combina los ficheros, quita las columnas que sobren, revisa los tipos y renombra las consultas. En la vista *Modelo*, crea las relaciones e indica su cardinalidad y la dirección del filtro. Añade una captura del modelo.
- **Ej3-b (0,5).** Crea tres medidas DAX y muéstralas en tarjetas: número de empresas, retorno diario medio (%) y volatilidad (desviación típica poblacional del retorno diario).
- **Ej3-c (0,4).** Crea en la tabla de hechos una **columna calculada** `Tipo_Dia` (Alcista / Bajista / Lateral con ±1 % de `Variacion_Intradia_Pct`) y muestra cuántos días hay de cada tipo. Explica por qué aquí conviene una columna calculada y no una medida.
- **Ej3-d (0,6).** En una página nueva, construye: (1) el retorno medio por sector, (2) la relación entre el sentimiento medio y el retorno medio de cada empresa y (3) la evolución del cierre con un segmentador por empresa. Elige el tipo de gráfico de cada uno y justifícalo. Comenta en dos líneas lo que observas.
- **Ej3-e (opcional).** Haz un histograma del retorno diario con intervalos de 0,5 puntos y comenta su forma.

## Bloque 4 — Aprendizaje no supervisado y MLOps (3 puntos)

Entrada: `hecho_cotizacion`. Salidas: `examen/salida/lake/features` y `examen/salida/mlruns`.
Empresa: **Banco Santander (`SAN.MC`)**. Features: `Variacion_Intradia_Pct`, `Rango_Dia_Pct` y `Retorno_Diario_Pct`.

- **Ej4-a (0,6).** Crea las funciones de un *feature store* hecho a mano: una para guardar las features de SAN (con su clave y una columna `version`) en Delta y otra para recuperar una versión concreta. Guarda la versión 1, recupérala y muestra cuántas filas tiene y 3 de ellas. Justifica si hay que eliminar alguna fila.
- **Ej4-b (0,8).** Crea un pipeline `VectorAssembler → StandardScaler → KMeans` con `k = 3` y entrénalo dentro de una *run* de MLflow (experimento `examen_kmeans_SAN`). Registra como parámetros `k`, la *seed*, las features y la versión de las features, y como métrica la *silhouette*. Muestra la silhouette y, para cada cluster, el número de días y la media de cada feature. Interpreta en un `print` qué tipo de día representa cada cluster y explica por qué hace falta el `StandardScaler`.
- **Ej4-c (0,9).** Con Hyperopt, busca el mejor `k` entre 2 y 8 (6 evaluaciones, maximizando la silhouette) y registra cada intento como una run en MLflow. Fija las dos semillas y explica en un comentario qué fija cada una. Muestra el `k` elegido.
- **Ej4-d (0,7).** Crea una función que recupere todas las runs del experimento, las ordene por la métrica y muestre, por cada run, su id, los parámetros guardados y la silhouette.
- **Ej4-e (opcional).** Recupera la versión 1 de las features, reentrena dos veces con el `k` elegido y comprueba que la silhouette es idéntica. Explica por qué esto demuestra la reproducibilidad.
