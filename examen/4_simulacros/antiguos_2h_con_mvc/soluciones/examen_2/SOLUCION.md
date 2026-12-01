# Solución — Examen Simulado 2 (Nivel Medio): Consumo eléctrico por CCAA

Esta carpeta contiene el **mini-proyecto MVC completo y ejecutable** de las Partes A y C, junto con la guía detallada de la **Parte B (Power BI Desktop con DAX intermedio)**, respuestas a los apartados de reflexión, criterios de evaluación y errores típicos.

---

## Ejecución del proyecto MVC (Partes A y C)

Desde `examen/4_simulacros/antiguos_2h_con_mvc/soluciones/examen_2/` con el entorno `aplicacion2026` activado:

```bash
python main.py
```

### Estructura del proyecto

- [main.py](main.py): orquesta el orden de los ejercicios con etiquetas `# EjX-y` y `print("EjX-y")`.
- [src/config/spark_session.py](src/config/spark_session.py): `SparkSession` local con extensiones Delta Lake.
- [src/config/paths.py](src/config/paths.py): rutas relativas (`../../datos/examen2`, `data/lake/`, `data/export/gold/`, `mlruns/`).
- [src/models/delta_lake.py](src/models/delta_lake.py): escritura/lectura Delta, `merge_upsert` (`whenMatchedUpdateAll` + `whenNotMatchedInsertAll`), `DELETE`, `versionAsOf`, `RESTORE` y export Parquet con `coalesce(1)`.
- [src/models/consumo_data.py](src/models/consumo_data.py): `unpivot`, parseo de fechas en 2 formatos (`yyyy-MM-dd` y `dd/MM/yyyy`), limpieza de comas decimales y `"N/A"`, normalización de nombres inconsistentes en `ccaa_info.json` y comprobación `left_anti`.
- [src/models/gold_data.py](src/models/gold_data.py): `hecho_consumo`, `dim_ccaa` y `dim_fecha` (con `Es_Fin_Semana`).
- [src/models/ml_gmm.py](src/models/ml_gmm.py): `Pipeline` (`VectorAssembler` → `StandardScaler` → `GaussianMixture`), extracción de `prob_max` con `vector_to_array` + `array_max`, Hyperopt y MLflow.
- [src/views/console_view.py](src/views/console_view.py): presentación por consola y comentarios.
- [src/controllers/exam_controller.py](src/controllers/exam_controller.py): coordinación de ejercicios.

> [!WARNING]
> **Cuidado en Spark 4.0 (modo ANSI) y MLflow 3.18+:**
> 1. En Spark 4.0, `spark.sql.ansi.enabled` está activo por defecto: si intentas hacer `to_date("15/01/2025", "yyyy-MM-dd")` o `.cast("double")` sobre `"N/A"` directamente, Spark lanza excepción en vez de devolver `null`. Por eso en [consumo_data.py](src/models/consumo_data.py) se discrimina primero el formato de fecha con `F.when(F.col("Fecha").contains("/"), ...)` y se convierten `"N/A"` / `""` a `None` antes del cast.
> 2. En MLflow 3.18+, el tracking local usa `sqlite:///mlruns/mlflow.db` (en lugar de `file:///.../mlruns`, que requiere `MLFLOW_ALLOW_FILE_STORE=true`).

---

## Resultados verificados de referencia (Partes A y C)

| Ejercicio | Resultado esperado tras ejecutar `python main.py` |
|---|---|
| `Ej1-a` | `bronze/consumo_ancho`: **157 filas** (9 columnas `string`) · `bronze/ccaa`: **8 filas**. |
| `Ej1-b` | Tras `unpivot` y limpieza: `silver/consumo` pasa a **1.198 filas** (`151 días × 8 CCAA - 10 celdas N/A o vacías`, con 6 fechas duplicadas eliminadas). `silver/ccaa`: **8 CCAA** normalizadas. Anti-join (`left_anti`): **0 filas sin cruce**. |
| `Ej1-c` | `MERGE` incremental: **1.198 → 1.278 filas** (+80 filas nuevas de los 10 días de junio × 8 CCAA). `Madrid 2025-05-29` se actualiza de **106.333,98 MWh** a **111.650,68 MWh** (+5 %). 2ª ejecución del `MERGE`: **1.278 filas** (idempotente). |
| `Ej1-d` | `DELETE CCAA = 'Aragon'`: **1.278 → 1.118 filas** (-160 filas). `versionAsOf` versión previa: **1.278 filas**. Tras `RESTORE`: **1.278 filas**. |
| `Ej1-e` | Export Parquet (`coalesce(1)`): `hecho_consumo` (**1.278**), `dim_ccaa` (**8**), `dim_fecha` (**161** días del `2025-01-01` al `2025-06-10`). |
| `Ej3-a` | `GMM (k=3, seed=42)`: `weights=[0.3748, 0.3748, 0.2504]`, `logLikelihood = 2360.76`, `Silhouette = 0.3561`, registros ambiguos (`prob_max < 0.70`): **0** (las 8 CCAA forman subpoblaciones muy separadas). |
| `Ej3-b` y `Ej3-c` | Hyperopt (`max_evals=6`, dos seeds): ganador **`k = 4, maxIter = 50`** con **`Silhouette = 0.6623`** y `log_likelihood = 5287.38` (superando claramente a `k=2` `0.5052` y `k=3` `0.3561`). |
| `Ej3-d` | Perfiles para `k = 4`: **Clúster 0** (160 filas, País Vasco: consumo industrial alto por habitante `22,65 kWh/hab`, ratio renovable `30,42`); **Clúster 1** (480 filas, Galicia/CyL/Aragón: consumo moderado `36.879 MWh` y enorme excedente renovable, ratio `3,88`); **Clúster 2** (479 filas, Andalucía/Cataluña/Valencia: alto consumo `101.480 MWh`, ratio `14,94`); **Clúster 3** (159 filas, Madrid: alto consumo `105.068 MWh` y muy baja capacidad renovable local, ratio `75,05`). |

---

## Solución de la Parte B — Power BI Desktop con DAX intermedio

### Ej2-a: Importación y modelo en estrella

1. Conectar con el conector **Carpeta** → *Transformar datos* a `data/export/gold/hecho_consumo`, `dim_ccaa` y `dim_fecha`.
2. En cada consulta: filtrar `Extension = ".parquet"` → **Combinar archivos** (`⤓⤓`) → quitar `Source.Name` → comprobar tipos (`Fecha` como Fecha, `Es_Fin_Semana` como Verdadero/Falso, `Consumo_MWh` y ratios como Decimal) → renombrar consulta → **Cerrar y aplicar**.
3. En vista **Modelo**, configurar relaciones `1:*` con dirección de filtro **única**:
   - `dim_ccaa[CCAA]` → `hecho_consumo[CCAA]`
   - `dim_fecha[Fecha]` → `hecho_consumo[Fecha]`
4. Seleccionar `dim_fecha` → *Herramientas de tabla* → **Marcar como tabla de fechas** (`Fecha`). Recomendable también ordenar `Nombre_Mes` por `Mes` y `Dia_Semana` por `Dia_Semana_Num`.

### Ej2-b: Medidas DAX intermedias

Crear todas en la tabla `hecho_consumo`:

```dax
Consumo Total MWh = SUM(hecho_consumo[Consumo_MWh])
```

```dax
Consumo Medio Diario MWh = AVERAGE(hecho_consumo[Consumo_MWh])
```

```dax
Consumo Fin de Semana MWh =
CALCULATE(
    [Consumo Total MWh],
    dim_fecha[Es_Fin_Semana] = TRUE()
)
```

```dax
% Consumo Fin de Semana =
DIVIDE(
    [Consumo Fin de Semana MWh],
    [Consumo Total MWh],
    0
)
```
*(Aplicar formato **Porcentaje**, 2 decimales.)*

```dax
Consumo YTD MWh =
TOTALYTD(
    [Consumo Total MWh],
    dim_fecha[Fecha]
)
```

### Ej2-c: Visualizaciones e histograma con bins

1. **Tarjetas KPI (3):** `Consumo Total MWh` (~96 millones MWh en el periodo), `% Consumo Fin de Semana` (~24,8 % frente a ~28,6 % de días de calendario, reflejando la caída de fin de semana) y `Consumo YTD MWh`.
2. **Segmentador:** `dim_ccaa[zona]` (`Centro`, `Este`, `Norte`, `Sur`).
3. **Gráfico de líneas mensual:**
   - Eje X: `dim_fecha[Nombre_Mes]` (ordenado por `Mes`, o `dim_fecha[Fecha]` en jerarquía Mes).
   - Eje Y: `[Consumo Total MWh]` y `[Consumo YTD MWh]` (eje secundario para YTD si se busca comparar escalas, o en dos gráficos sincronizados).
4. **Histograma con bins de `Consumo_MWh`:**
   - Panel *Datos* → clic derecho en `hecho_consumo[Consumo_MWh]` → **Nuevo grupo**.
   - *Tipo de grupo*: **Discretizar**.
   - *Tipo de discretización*: **Tamaño del bin** = `10000` (o **Número de discretizaciones** = `10`). Aceptar (crea `Consumo_MWh (discretizaciones)`).
   - Añadir un **Gráfico de columnas agrupadas**:
     - Eje X: `Consumo_MWh (discretizaciones)`.
     - Eje Y: `hecho_consumo[Consumo_MWh]` con agregación **Recuento**.
5. **Gráfico de barras:**
   - Eje Y: `dim_ccaa[CCAA]`.
   - Eje X: `[Consumo Medio Diario MWh]`.

### Ej2-d: Razonamiento y qué debería observarse

- **`CALCULATE` vs filtro visual:** un filtro en el visual o segmentador afecta a **todas** las medidas de ese visual (o página). `CALCULATE([Consumo Total MWh], dim_fecha[Es_Fin_Semana] = TRUE())` modifica el contexto de filtro **solo para esa medida**, permitiendo coexistir en el mismo cálculo o visual con `[Consumo Total MWh]` (todos los días) para calcular el cociente `% Consumo Fin de Semana`.
- **`DIVIDE(a, b, 0)` vs `a / b`:** `DIVIDE` gestiona de forma segura la división por cero devolviendo el valor alternativo (`0` o `BLANK()`) en lugar de `Infinity` o error en el visual cuando una selección filtrada no tiene filas.
- **Histograma de `Consumo_MWh`:** presenta una distribución claramente **multimodal** (varios picos: ~30k–55k MWh para Aragón/CyL/Galicia/País Vasco, ~75k MWh para Valencia, y ~100k–130k MWh para Madrid/Andalucía/Cataluña). Esto ocurre porque estamos mezclando en un mismo histograma CCAA con tamaños de población muy dispares; al filtrar por una sola zona o CCAA, cada subpoblación se vuelve aproximadamente unimodal (con un pequeño hombro inferior correspondiente a los fines de semana).
- **Fines de semana vs laborables:** los sábados y domingos representan el 28,6 % de los días de la semana (`2/7`), pero su peso en el consumo total baja a ~24–25 % porque el consumo diario cae ~18 % respecto a los días laborables (menor actividad industrial y de oficinas).

---

## Respuestas de referencia a los "Comenta" (Partes A y C)

- **Ej1-a (formato ancho):** En formato ancho cada CCAA es una columna fija: añadir una nueva CCAA rompe el esquema, obliga a duplicar expresiones de limpieza por columna, impide cruzar directamente con `dim_ccaa` y sobrecarga los metadatos en el driver. `unpivot` lo convierte a formato largo `(Fecha, CCAA, Consumo_MWh)`, natural para PySpark, Parquet y Power BI.
- **Ej1-c (`MERGE` idempotente):** Con `whenMatchedUpdateAll()` + `whenNotMatchedInsertAll()` sobre `(Fecha, CCAA)`, las 5 fechas repetidas no se duplican, las 5 corregidas sobreescriben el consumo antiguo con el consolidado (+5 %) y los 10 días nuevos se insertan. Repetir el `MERGE` deja el conteo intacto (`1.278` filas), demostrando idempotencia.
- **Ej3-a (GMM vs KMeans):** A diferencia de KMeans (asignación dura por distancia euclidiana al centroide más cercano, asumiendo clústeres esféricos), GMM modela cada clúster como una gaussiana con media, covarianza y peso propios, y asigna a cada fila un **vector de probabilidades** cuya suma es 1 (asignación blanda), lo que permite detectar puntos frontera (`prob_max < 0.70`).
- **Ej3-c (`silhouette` vs `log_likelihood`):** Aunque en este experimento `k=4` maximiza ambas métricas entre los `k` evaluados (`2, 3, 4`), en general la `log_likelihood` crece de forma monótona al aumentar `k` porque más gaussianas se ajustan mejor a los puntos de entrenamiento (sobreajuste). Por eso en GMM se penaliza la complejidad con **AIC/BIC** o se complementa con un índice de separación interna como **Silhouette**.

---

## Criterios de corrección y errores típicos

| Criterio | Peso | Errores típicos a evitar |
|---|---|---|
| `unpivot` + 2 formatos de fecha + comas (`Ej1-b`) | 1,25 pts | Llamar a `to_date` con un único formato (pierde el 30 % de fechas o falla en Spark 4.0 ANSI); olvidar normalizar `"C. Valenciana"` o quitar tildes en `ccaa_info.json` (falla el cruce). |
| `MERGE` con actualización e inserción (`Ej1-c`) | 1,00 pts | Poner solo `whenNotMatchedInsertAll()` sin `whenMatchedUpdateAll()`: inserta junio pero **ignora** los 5 días corregidos de mayo. |
| `DELETE` + `versionAsOf` + `RESTORE` (`Ej1-d`) | 0,75 pts | Olvidar ejecutar `restoreToVersion`: la capa gold y el modelo ML se construirían sin Aragón. |
| DAX `CALCULATE`, `DIVIDE`, `TOTALYTD` (`Ej2-b`) | 1,00 pts | No marcar `dim_fecha` como tabla de fechas (puede hacer que `TOTALYTD` falle o dé resultados inesperados); usar `/` en vez de `DIVIDE`. |
| GMM + `probability` + `log_likelihood` (`Ej3-a`, `Ej3-b`) | 2,00 pts | Usar `best["maxIter"]` sin traducir el índice devuelto por `hp.choice` (`0`/`1` en vez de `50`/`100`); olvidar extraer `prob_max` del vector `probability` con `vector_to_array`. |
