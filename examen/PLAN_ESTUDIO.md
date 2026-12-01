# Plan de estudio — examen práctico de Minería de Datos

## Lo que sabemos del examen

- **4,5 puntos**, ejercicios **encadenados** de unos **0,75 puntos** (el de Hyperopt reutiliza el pipeline del anterior, etc.).
- **No hace falta MVC.** Un script plano con `# EjN` + `print("EjN")` y alguna función reutilizable basta.
- Los datos **no vienen en CSV** y tienen una estructura distinta a la de las prácticas → **StructType** y, si quieres verlos, `show()` o pasarlos a CSV.
- Algoritmos: **KMeans y GaussianMixture** (DBSCAN no, porque no está en Spark).
- Chuleta con los métodos: la da la profesora. Lo que puntúa es saber **encadenar** los pasos y **explicar** con `print`.
- La lista de la profesora ([Preguntas_de_examen.pdf](0_material_oficial/Preguntas_de_examen.pdf)) incluye **3 preguntas de Power BI** (Ej10–12). No lo descartes.

Fuentes: [notas-examen.txt](0_material_oficial/notas-examen.txt) y la lista de la profesora.

---

## Las sesiones

Cada sesión es de unas **2 horas**. Si vas justo de tiempo, las marcadas con ⭐ son las imprescindibles.

### Sesión 1 ⭐ — Entender la P3 (sin código)
1. Lee [1_p3_explicada/P3_explicada.md](1_p3_explicada/P3_explicada.md), **partes 1 y 3** (ideas y qué hizo Álvaro).
2. Con eso en la cabeza, lee la Clase 1 del [enunciado de la P3](0_material_oficial/P3_Enunciado.pdf): KMeans, feature store, seed, Pipeline, Hyperopt, MLflow.
3. Ejecuta la P3 de Álvaro para ver las salidas reales (desde la raíz del repo, entorno `aplicacion2026`):
   ```powershell
   python main.py
   ```
   Mientras corre, sigue en [src/controllers/ml_controller.py](../src/controllers/ml_controller.py) qué hace cada `ejecutar_ejN`. Para ver las runs en el navegador:
   ```powershell
   mlflow ui --backend-store-uri mlruns
   ```
4. Responde en voz alta la **autoevaluación** del final de la guía (parte 4). Lo que falles, vuelve a leerlo.

### Sesión 2 ⭐ — Escribir la P3 tú en script plano
1. Estudia la **parte 2** de la guía (el código mínimo).
2. Cierra la guía y escribe en un fichero nuevo, de memoria y con la chuleta: pipeline → bucle de k con MLflow → Hyperopt → recuperar runs. Compara con la guía y corrige.
3. Repite el paso 2 hasta que te salga en **menos de 20 minutos**.
4. Lee la Clase 2 del enunciado (GaussianMixture y correlación) y la [memoria de la P3](../memoria/memoria_p3.tex) para ver las conclusiones redactadas.

### Sesión 3 ⭐ — Preguntas de la profesora, Spark (Ej1–Ej9)
1. Genera los datos: `python examen/2_preguntas_profe/preparar_datos.py`.
2. Resuelve **Ej1 a Ej9** de [2_preguntas_profe/enunciados.md](2_preguntas_profe/enunciados.md) en tu propio script. Cronométrate: unos **5–7 minutos por ejercicio**.
3. Corrige con [soluciones.py](2_preguntas_profe/soluciones.py) y las salidas de referencia del enunciado.
4. Apunta en una lista los que necesitaste mirar. Esa lista es lo que repasas el día antes.

Patrones que tienen que salirte solos: `StructType` + `dateFormat` · `F.when().when().otherwise()` · `groupBy().agg(... .alias())` · `Window.partitionBy().orderBy()` + `F.lag` · `DeltaTable.forPath().delete()` + `.history()`.

### Sesión 4 ⭐ — Preguntas de la profesora, ML (Ej13–Ej16) + Power BI (Ej10–Ej12)
1. **Ej13 a Ej16** en tu script. Son la P3 condensada: si la sesión 2 fue bien, deberían salir en 30 minutos.
2. Corrige con la solución.
3. **Ej10 a Ej12** en Power BI Desktop sobre `data/export/gold/` (pasos de carga en el enunciado). Si te sobra tiempo, [3_repaso_por_tema/02_powerbi_gold.md](3_repaso_por_tema/02_powerbi_gold.md).

### Sesión 5 — Simulacro v3 cronometrado (45 min)
1. [4_simulacros/v3_proyectos_idi/Examen_simulacro_v3.md](4_simulacros/v3_proyectos_idi/Examen_simulacro_v3.md): datos JSON con **campos anidados** (`convocatoria.anio`) y **listas** (`socios` → `F.size`). Es lo más parecido al examen real.
   No trae datos: pídeme que te los genere o invéntate 20 líneas de JSON a mano (también es buena práctica).
2. 45 minutos, solo chuleta. Lo que no te dé tiempo, márcalo.
3. Revisa con la solución del v2, que tiene ejercicios del mismo tipo.

### Sesión 6 — Simulacro v2 completo
[4_simulacros/v2_innovacion/](4_simulacros/v2_innovacion/): 6 ejercicios × 0,75, con datos y solución ejecutada. Hazlo en 60 minutos y corrige con `Solucion_v2.md`.

### Sesión 7 (opcional) — Repaso por temas
Solo de lo que hayas fallado: [3_repaso_por_tema/](3_repaso_por_tema/) tiene guías y ejercicios graduados (★ a ★★★) de Spark + Delta, Power BI y ML.
**Ojo**: esas guías y los simulacros de `antiguos_2h_con_mvc/` están escritos con MVC. Quédate con el contenido; la estructura MVC no hace falta.

### El día antes
- Repasa tu lista de fallos de las sesiones 3 y 4.
- Escribe una vez, de memoria, el esqueleto de la P3 (parte 2 de la guía).
- Repasa las dos semillas y por qué se devuelve `-silhouette`. Es casi seguro que lo pregunten.

---

## Chuleta mental de errores típicos

| Error | Síntoma | Solución |
|---|---|---|
| Fecha con formato no ISO sin `dateFormat` | La columna sale toda `NULL` | `.option("dateFormat", "dd/MM/yyyy")` |
| `lag` sin `partitionBy` | El primer día de una empresa se compara con el último de otra | `Window.partitionBy("Ticker").orderBy("Fecha")` |
| Columna que mezcla números y `"-"` | Error de tipos o `NULL` | `.cast("string")` en la rama numérica |
| Hyperopt con silhouette | Elige el **peor** k | `"loss": -silhouette` |
| `hp.quniform` | KMeans falla porque k es `3.0` | `int(params["k"])` |
| `hp.choice` | `fmin` devuelve el índice, no el valor | `space_eval(espacio, mejor)` |
| `search_runs` | `KeyError` | Las columnas son `params.k` y `metrics.silhouette` (con prefijo) |
| Runs acumuladas | Salen más runs de las esperadas | Es normal: cada ejecución añade runs. Usa otro experimento o borra `mlruns` |
| Ordenar ascendente con nulos | Salen `NULL` arriba | `filter(col.isNotNull())` antes |
