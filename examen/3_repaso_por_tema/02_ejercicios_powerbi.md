# Bloque 2 — Ejercicios prácticos de Power BI sobre la capa Gold

Colección de **14 ejercicios graduados** (`★` básico, `★★` nivel examen estándar, `★★★` nivel avanzado / sobresaliente) diseñados al estilo de las prácticas y el examen de MDAT sobre la capa gold del IBEX-35 (`data/export/gold/`).

> **Cómo trabajar esta hoja:** intenta resolver cada ejercicio en **Power BI Desktop** antes de abrir las soluciones. Si te atascas, despliega primero **Pasos esperados (pista)** y solo al final comprueba **Solución completa** (pasos exactos de interfaz en español, fórmulas DAX, resultados de referencia y frase de justificación para el informe).

### Mapa rápido de ejercicios

| Ej | Nivel | Tiempo aprox. | Tema principal |
|---|:---:|---:|---|
| Ej1 | ★ | 6 min | Importar las 4 tablas gold (conector Carpeta + parámetro `RutaGold`) |
| Ej2 | ★ | 5 min | Montar y depurar el modelo en estrella (evitar copo de nieve) |
| Ej3 | ★ | 4 min | Panorama general con Tarjetas y medidas DAX explícitas |
| Ej4 | ★ | 6 min | Línea temporal de `Close` + segmentador de selección única + interacciones |
| Ej5 | ★★ | 6 min | Efecto viernes: barras ordenadas con *Ordenar por columna* |
| Ej6 | ★★ | 7 min | Histograma de retornos diarios con bins (*Nuevo grupo → Discretizar*) |
| Ej7 | ★★ | 10 min | Dispersión / burbujas (Sentimiento vs Retorno por sector) + correlación Pearson |
| Ej8 | ★★ | 8 min | Ranking Top 5 empresas: filtro *Top N* vs DAX `RANKX` y `%` sobre volumen total |
| Ej9 | ★★ | 10 min | Inteligencia de tiempo: tabla calendario continua, `TOTALYTD` y `SAMEPERIODLASTYEAR` |
| Ej10 | ★★ | 8 min | Variación porcentual mensual (`DATEADD` + `DIVIDE`) |
| Ej11 | ★★ | 8 min | Matriz `Sector × Mes` con mapa de calor condicional y etiqueta `SWITCH` |
| Ej12 | ★★★ | 10 min | Retorno acumulado compuesto (`PRODUCTX`) y exceso de retorno vs IBEX (`REMOVEFILTERS`) |
| Ej13 | ★★★ | 15 min | Dashboard completo de una página: distribución, tema y justificación |
| Ej14 | ★★★ | 12 min | Visualización de resultados de clustering (KMeans / GMM) en Power BI |

---

## Ej1 (★) — Conectar e importar las 4 tablas de la gold con `RutaGold`

**Enunciado:** Conecta Power BI Desktop en blanco a las cuatro tablas Parquet exportadas en `data/export/gold/` (`hecho_cotizacion`, `dim_empresa`, `dim_sector`, `dim_fecha`) usando el conector **Carpeta** y un parámetro `RutaGold` para evitar rutas fijas. Limpia los ficheros auxiliares de Spark, revisa los tipos de datos, renombra las consultas (`hechos`, `dim_empresa`, `dim_sector`, `dim_fecha`) y desactiva *Fecha/hora automática*.

<details>
<summary>Pasos esperados (pista)</summary>

1. Desactiva *Fecha/hora automática* en las opciones del archivo actual.
2. Abre Power Query y crea el parámetro de texto `RutaGold` apuntando a `...\data\export\gold`.
3. Importa cada carpeta con el conector **Carpeta → Transformar datos** (nunca *Cargar*).
4. En cada tabla: filtra `Extension = ".parquet"`, pulsa **Combinar archivos** (`⤓⤓` en `Content`), borra `Source.Name`, revisa tipos y renombra la consulta.
5. Sustituye la ruta fija por `RutaGold & "\..."` en la consulta y en su `Archivo de ejemplo`.
6. Pulsa **Cerrar y aplicar** y verifica el número de filas de cada tabla.

</details>

<details>
<summary>Solución completa</summary>

### Pasos exactos en Power BI Desktop
1. **Desactivar fecha automática:** **Archivo → Opciones y configuración → Opciones → Archivo actual → Carga de datos** → desmarca **Inteligencia de tiempo: Fecha/hora automática** → **Aceptar**.
2. **Abrir Power Query y crear `RutaGold`:** **Inicio → Transformar datos** → dentro del editor, **Inicio → Administrar parámetros → Parámetro nuevo**:
   - **Nombre:** `RutaGold`
   - **Tipo:** `Texto`
   - **Valor actual:** `C:\ruta\a\ibex-analytics-platform\data\export\gold` (sin `\` final) → **Aceptar**.
3. **Conectar la primera tabla (`hecho_cotizacion`):** dentro de Power Query, **Inicio → Nuevo origen → Más… → Archivo → Carpeta → Conectar** → selecciona `...\data\export\gold\hecho_cotizacion` → **Aceptar** → pulsa **Transformar datos**.
4. **Limpiar y combinar:**
   - Despliega `▾` en la columna **`Extension`** → deja marcada solo **`.parquet`** → **Aceptar** (esto descarta `_SUCCESS` y los `.crc`).
   - En la columna **`Content`**, haz clic en el icono **`⤓⤓` (Combinar archivos)** → **Aceptar**.
   - Clic derecho sobre **`Source.Name`** → **Quitar**.
   - Revisa los tipos: `Date` (*Fecha*), `Volume` (*Número entero*), precios/porcentajes/Sentimiento (*Número decimal*), `Ticker` y `Sector` (*Texto*).
   - Renombra la consulta a **`hechos`**.
5. **Parametrizar la ruta en el Editor avanzado:** selecciona `hechos` → **Inicio → Editor avanzado** y cambia la primera línea:
   ```powerquery
   Origen = Folder.Files(RutaGold & "\hecho_cotizacion"),
   ```
   Haz lo mismo en su consulta auxiliar **`Archivo de ejemplo`** (dentro de *Consultas auxiliares*).
6. **Repetir pasos 3–5** para `dim_empresa`, `dim_sector` y `dim_fecha` (verificando enteros en `MarketCap`, `Anio`, `Trimestre`, `Mes`, `Dia_Semana_Num` y fecha en `Date`).
7. Pulsa **Inicio → Cerrar y aplicar**.

### Qué debería verse
Al revisar la **Vista de tabla** (icono central izquierdo), los recuentos en la barra inferior deben coincidir con Spark:
- `hechos`: **19 152 filas** (15 columnas)
- `dim_empresa`: **36 filas** (9 columnas)
- `dim_sector`: **11 filas** (1 columna)
- `dim_fecha`: **532 filas** (6 columnas)

### Cómo justificarlo en el informe
> *"Las cuatro tablas de la capa gold se importan en modo Import mediante el conector Carpeta, filtrando `Extension = ".parquet"` antes de combinar archivos para descartar los ficheros de control de Spark (`_SUCCESS` y `.crc`). Todas las consultas leen su ruta a partir del parámetro `RutaGold`, de modo que el informe puede actualizarse en cualquier ordenador cambiando un único valor desde Editar parámetros, y sobrevive a regeneraciones de la gold aunque cambie el UUID de los `part-*.parquet`."*

</details>

---

## Ej2 (★) — Montar y depurar el modelo en estrella

**Enunciado:** En la **Vista de modelo**, configura el modelo en estrella entre `hechos` y las tres dimensiones (`dim_empresa`, `dim_sector`, `dim_fecha`). Corrige cualquier relación en copo de nieve que Power BI haya autodetectado y evita que las columnas numéricas de las dimensiones se sumen por defecto.

<details>
<summary>Pasos esperados (pista)</summary>

1. Revisa qué relaciones ha creado automáticamente Power BI en la **Vista de modelo**.
2. Busca si existe una línea entre `dim_empresa` y `dim_sector` (copo de nieve) y si la línea `hechos → dim_sector` aparece discontinua (inactiva).
3. Elimina la relación entre dimensiones y activa la relación directa desde `hechos`.
4. Comprueba que las 3 relaciones son `*:1` y dirección **Única**.
5. Cambia **Resumen → No resumir** en los campos numéricos de `dim_fecha` y `dim_empresa`.

</details>

<details>
<summary>Solución completa</summary>

### Pasos exactos en Power BI Desktop
1. Entra en la **Vista de modelo** (tercer icono lateral izquierdo).
2. **Corregir el copo de nieve autodetectado:**
   - Clic derecho sobre la línea **`dim_empresa[Sector] → dim_sector[Sector]`** → **Eliminar** → **Sí**.
   - Doble clic sobre la línea discontinua **`hechos[Sector] → dim_sector[Sector]`** → marca la casilla **Activar esta relación** → verifica **Cardinalidad: Varios a uno (`*:1`)** y **Dirección de filtro cruzado: Única** → **Aceptar**.
3. **Verificar las otras dos relaciones** (doble clic en cada línea; si falta alguna, arrastra desde `hechos` hasta la dimensión):
   - `hechos[Ticker]` (`*`) → `dim_empresa[Ticker]` (`1`) | Dirección: **Única** | Activa.
   - `hechos[Date]` (`*`) → `dim_fecha[Date]` (`1`) | Dirección: **Única** | Activa.
4. **Desactivar resúmenes indebidos:** en el panel **Datos** (o seleccionando varias columnas con `Ctrl` en la Vista de modelo), marca `dim_fecha[Anio]`, `Trimestre`, `Mes`, `Dia_Semana_Num` y `dim_empresa[MarketCap]`, `Beta`, `DividendYield`, `RecomendacionMedia` → panel **Propiedades → Avanzado → Resumir por → Ninguno** (o en la Vista de tabla: **Herramientas de columnas → Resumen → No resumir**).
5. Coloca `hechos` en el centro del diagrama y las tres dimensiones alrededor para sacar una captura limpia.

### Qué debería verse
Un diagrama simétrico en estrella con `hechos` en el centro y **exactamente tres líneas continuas**, todas con `*` en el lado de `hechos`, `1` en el lado de cada dimensión y la flecha de filtro apuntando **desde la dimensión hacia `hechos`**. Ninguna línea conecta dos dimensiones entre sí.

### Cómo justificarlo en el informe
> *"El modelo sigue un esquema en estrella puro con `hechos` en el centro y tres dimensiones (`dim_empresa`, `dim_fecha`, `dim_sector`) unidas directamente por relaciones activas `*:1` de dirección única. Se eliminó la relación autodetectada `dim_empresa → dim_sector` para evitar un esquema en copo de nieve que dejaba inactiva la relación directa con el hecho. Esta arquitectura evita redundancia de atributos descriptivos en las 19 152 cotizaciones, garantiza propagación inequívoca de filtros sin ambigüedad y resuelve cada consulta con un único salto."*

</details>

---

## Ej3 (★) — Panorama general con Tarjetas y medidas DAX explícitas

**Enunciado:** Crea una fila superior de tarjetas KPI que muestre el panorama global del dataset: número de empresas, número de sesiones, retorno medio diario (%) y sentimiento medio. Debes definir las cuatro cifras como **medidas DAX explícitas** en la tabla `hechos` (sin usar agregaciones implícitas arrastrando columnas).

<details>
<summary>Pasos esperados (pista)</summary>

1. Selecciona la tabla `hechos` y usa **Herramientas de tablas → Nueva medida** cuatro veces.
2. Usa `DISTINCTCOUNT` para empresas y sesiones, y `AVERAGE` para retorno y sentimiento.
3. Cuida el formato decimal de `Retorno medio %` (recuerda que en Spark ya viene multiplicado por 100).
4. Inserta el visual **Tarjeta (nueva)** (o cuatro visuales **Tarjeta** alineados arriba) y añade las 4 medidas.

</details>

<details>
<summary>Solución completa</summary>

### Fórmulas DAX (creadas en `hechos`)
En la **Vista de informe**, selecciona `hechos` en el panel **Datos** → **Herramientas de tablas → Nueva medida** y crea una a una:

```dax
Empresas = DISTINCTCOUNT(hechos[Ticker])
```
- Formato (**Herramientas de medición**): Número entero (`0`).

```dax
Sesiones = DISTINCTCOUNT(hechos[Date])
```
- Formato: Número entero (`0`).

```dax
Retorno medio % = AVERAGE(hechos[Retorno_Diario_Pct])
```
- Formato: Número decimal con **2 decimales** (`0.00`). **No** pongas formato `%` porque `Retorno_Diario_Pct` ya está en puntos porcentuales (`0.10` = 0,10 %).

```dax
Sentimiento medio = AVERAGE(hechos[Sentimiento])
```
- Formato: Número decimal con **2 decimales** (`0.00`).

### Pasos de interfaz para el visual
1. Haz clic en una zona vacía del lienzo → en **Visualizaciones**, elige **Tarjeta (nueva)** (permite colocar las 4 métricas en un solo bloque horizontal perfectamente alineado).
2. Arrastra al campo **Datos**: `[Empresas]`, `[Sesiones]`, `[Retorno medio %]` y `[Sentimiento medio]`.
3. Coloca el visual ocupando todo el ancho de la **banda superior** de la página.
4. En **Formato → Diseño**, verifica orientación **Horizontal** y separación equilibrada.

### Qué debería verse
- **Empresas:** `36`
- **Sesiones:** `532`
- **Retorno medio %:** `0,10` (equivale a +0,10 % diario medio)
- **Sentimiento medio:** `50,39` (prácticamente en el punto neutro de 50)

### Cómo justificarlo en el informe
> *"Se coloca un visual de Tarjeta en la parte superior para presentar de un vistazo el contexto global del índice antes de bajar a los gráficos. Se definen medidas DAX explícitas en lugar de arrastrar columnas porque Power BI resumiría por Suma (la suma de retornos carece de sentido), y porque `DISTINCTCOUNT` evita contar las 19 152 filas en lugar de las 36 empresas y 532 sesiones únicas. Además, `AVERAGE` ignora automáticamente los nulos legítimos del primer retorno de cada empresa y de las sesiones sin sentimiento."*

</details>

---

## Ej4 (★) — Evolución del precio con línea, segmentador e interacciones

**Enunciado:** Crea un gráfico de líneas con la evolución diaria del precio de cierre (`Close` como Promedio) por fecha (`dim_fecha[Date]`), añade su línea de tendencia y acompáñalo de un segmentador de `dim_empresa[Ticker]` con selección única. Configura las interacciones para que elegir una empresa **no altere** las tarjetas globales del Ej3.

<details>
<summary>Pasos esperados (pista)</summary>

1. Inserta un **Gráfico de líneas** con `dim_fecha[Date]` en Eje X y `hechos[Close]` (cambiado a *Promedio*) en Eje Y.
2. Activa la **Línea de tendencia** en la pestaña **Análisis** (lupa).
3. Inserta una **Segmentación de datos** con `dim_empresa[Ticker]` y activa **Selección única**.
4. Selecciona el segmentador → **Formato → Editar interacciones** → marca **Ninguno (`⊘`)** en la tarjeta del Ej3.
5. Prueba con `IDR.MC`, `TEF.MC` y `MRL.MC` y compara su tendencia.

</details>

<details>
<summary>Solución completa</summary>

### Pasos exactos en Power BI Desktop
1. **Gráfico de líneas:**
   - Clic en zona vacía → **Visualizaciones → Gráfico de líneas**.
   - **Eje X:** arrastra `dim_fecha[Date]` (nunca `hechos[Date]`, para que el filtro viaje desde la dimensión).
   - **Eje Y:** arrastra `hechos[Close]`, haz clic en la flecha `▾` del campo y cambia *Suma* por **Promedio** (o crea la medida `Precio Cierre Medio = AVERAGE(hechos[Close])`).
   - En **Visualizaciones → pestaña Análisis (icono lupa)** → activa **Línea de tendencia**.
   - En **Formato → General → Título**, pon `"Evolución del precio de cierre (€)"`.
2. **Segmentador de empresa:**
   - Clic en zona vacía → **Visualizaciones → Segmentación de datos**.
   - **Campo:** arrastra `dim_empresa[Ticker]`.
   - **Formato → Configuración de la segmentación → Selección → Selección única = Activado**.
   - Opcional (si quieres ahorrar espacio): **Configuración de la segmentación → Opciones → Estilo → Menú desplegable**.
3. **Editar interacciones:**
   - Selecciona el segmentador de `Ticker`.
   - Cinta superior **Formato → Editar interacciones**.
   - Sobre la tarjeta del Ej3, haz clic en el icono **`⊘` (Ninguno)**.
   - Sobre el gráfico de líneas, comprueba que está activo el icono **Filtrar (embudo)**.
   - Pulsa de nuevo **Formato → Editar interacciones** para salir.

### Qué debería verse
- La tarjeta del Ej3 mantiene siempre `36` empresas, `532` sesiones, `0,10` y `50,39` al cambiar de empresa.
- Al seleccionar **`IDR.MC`** (Indra): fuerte tendencia alcista de ~16,48 € a ~63,88 € (+287,6 %), ajustándose bien a la recta de tendencia.
- Al seleccionar **`TEF.MC`** (Telefónica): tendencia bajista de ~4,39 € a ~3,37 € (−23,2 %), con caída brusca entre octubre y noviembre de 2025.
- Al seleccionar **`MRL.MC`** (Merlin): comportamiento lateral/en campana (empieza en ~11,35 €, sube hasta ~15,75 € y vuelve a ~11,47 €); la línea de tendencia sale alcista pero **no capta el giro final**, demostrando que la recta debe leerse siempre junto a la serie real.

### Cómo justificarlo en el informe
> *"Se elige un gráfico de líneas porque representa la evolución continua de una magnitud a lo largo del tiempo, destacando tendencias, correcciones y puntos de giro. El segmentador de `Ticker` se configura en selección única porque promediar precios en euros de varias acciones distintas produciría una cifra artificial dominada por las acciones más caras. Las interacciones se desactivan sobre las tarjetas globales para conservar la referencia del IBEX completo."*

</details>

---

## Ej5 (★★) — Efecto viernes: barras ordenadas cronológicamente

**Enunciado:** Contrasta visualmente la hipótesis del *efecto viernes* (de las finanzas conductuales) representando `[Retorno medio %]` por día de la semana (`dim_fecha[Dia_Semana]`). Asegúrate de que el eje aparezca de lunes a viernes (y no por orden alfabético) y que el segmentador de `Ticker` no filtre este gráfico.

<details>
<summary>Pasos esperados (pista)</summary>

1. Ordena la columna `dim_fecha[Dia_Semana]` por `dim_fecha[Dia_Semana_Num]` usando **Ordenar por columna**.
2. Crea un **Gráfico de columnas agrupadas** (o barras) con `dim_fecha[Dia_Semana]` y `[Retorno medio %]`.
3. En los tres puntos `...` del visual, ordena por `Dia_Semana` en orden **ascendente**.
4. Desactiva la interacción desde el segmentador de `Ticker` (`⊘`).

</details>

<details>
<summary>Solución completa</summary>

### Pasos exactos en Power BI Desktop
1. **Ordenar los días cronológicamente:**
   - En el panel **Datos**, haz clic sobre **`dim_fecha[Dia_Semana]`** (que contiene `Monday`, `Tuesday`, `Wednesday`, `Thursday`, `Friday`).
   - En la cinta superior **Herramientas de columnas → Ordenar por columna → `Dia_Semana_Num`**.
   - *(Opcional)* Si prefieres los días en español, crea primero las columnas `Dia_Num_DAX` y `Dia_ES` (fórmula 33 de la guía) y ordena `Dia_ES` por `Dia_Num_DAX`.
2. **Construir el gráfico:**
   - Inserta un **Gráfico de columnas agrupadas** (las columnas verticales funcionan mejor para secuencias cortas de tiempo como lunes–viernes).
   - **Eje X:** `dim_fecha[Dia_Semana]`.
   - **Eje Y:** `[Retorno medio %]`.
   - Pulsa **`...` (Más opciones)** en la esquina del visual → **Ordenar eje → `Dia_Semana`** y de nuevo **`...` → Ordenar eje → Orden ascendente**.
   - En **Formato → Etiquetas de datos → Activado** (con 3 decimales en el valor para distinguir las centésimas).
   - En **Análisis → Línea constante en eje Y → Agregar línea** con valor `0` (o **Línea de promedio** para ver la referencia del 0,10 %).
3. **Interacción:** selecciona el segmentador de `Ticker` → **Formato → Editar interacciones** → pulsa **`⊘` (Ninguno)** sobre este gráfico para que refleje siempre el mercado completo.

### Qué debería verse
- El eje muestra **Monday → Tuesday → Wednesday → Thursday → Friday** en orden correcto.
- **Viernes** es el día con **menor** retorno medio (**0,028 %**), frente a valores entre **0,070 % y 0,170 %** del resto de días (miércoles y lunes lideran).

### Cómo justificarlo en el informe
> *"Se utiliza un gráfico de columnas para comparar la rentabilidad media entre las cinco categorías discretas de la semana, ordenadas cronológicamente mediante `Dia_Semana_Num` para evitar el orden alfabético por defecto. En este periodo de dos años del IBEX-35 no se cumple el efecto viernes clásico de las finanzas conductuales (que predice mayores subidas antes del fin de semana): de hecho, el viernes registra la media más baja (0,028 %). No obstante, las diferencias son de apenas centésimas de punto con ~105 sesiones por día, por lo que unas pocas jornadas extremas bastan para mover la media y no puede concluirse un patrón estructural."*

</details>

---

## Ej6 (★★) — Histograma de retornos diarios con bins (*Discretizar*)

**Enunciado:** Analiza la distribución estadística de los retornos diarios del IBEX-35 (`hechos[Retorno_Diario_Pct]`) construyendo un **histograma** con intervalos (bins) de tamaño `0,5` puntos porcentuales. Comenta la forma de la distribución, su simetría y la presencia de valores extremos (colas).

<details>
<summary>Pasos esperados (pista)</summary>

1. Power BI no tiene visual nativo de histograma: crea un campo discretizado con **clic derecho en `hechos[Retorno_Diario_Pct]` → Nuevo grupo → Discretizar**.
2. Fija **Tipo de discretización: Tamaño del bin** y escribe **`0,5`**.
3. Inserta un **Gráfico de columnas agrupadas** con el nuevo campo discretizado en el Eje X y `[Total Registros]` (o `Retorno_Diario_Pct` como **Recuento**) en el Eje Y.
4. Opcional: añade un filtro visual para recortar outliers extremos si quieres inspeccionar mejor el cuerpo central (p. ej., entre `-8` y `+8`), dejando constancia de los extremos en el comentario.

</details>

<details>
<summary>Solución completa</summary>

### Pasos exactos en Power BI Desktop
1. **Crear los bins:**
   - Panel **Datos → `hechos`** → clic derecho sobre **`Retorno_Diario_Pct`** → **Nuevo grupo**.
   - **Nombre:** `Retorno_Diario_Pct (bins 0,5)`.
   - **Tipo de grupo:** **`Discretizar`**.
   - **Tipo de discretización:** **`Tamaño del bin`**.
   - **Tamaño del bin:** `0,5` (o `0.5` según la configuración regional) → **Aceptar**.
2. **Medida de frecuencia (opcional pero limpia):**
   ```dax
   Sesiones con Retorno = COUNT(hechos[Retorno_Diario_Pct])
   ```
   *(Usa `COUNT` en lugar de `COUNTROWS` para no crear una barra `(En blanco)` con los 36 primeros días sin retorno).*
3. **Construir el histograma:**
   - Inserta un **Gráfico de columnas agrupadas**.
   - **Eje X:** `hechos[Retorno_Diario_Pct (bins 0,5)]`.
   - **Eje Y:** `[Sesiones con Retorno]`.
   - En **Formato → Eje X → Tipo:** `Continuo` (o `Categórico` ordenado ascendentemente por el bin).
   - En **Formato → Columnas → Diseño → Espacio entre categorías:** bájalo a `0 px` o `5 %` para que las barras queden pegadas como un histograma clásico.
   - En **Análisis → Línea constante en eje X** (si el eje es continuo): valor `0` para marcar el límite entre pérdidas y ganancias.

### Qué debería verse
- Una distribución con forma de **campana muy concentrada alrededor del 0 %** (la mayoría de sesiones caen entre `-2 %` y `+2 %`), ligeramente desplazada hacia valores positivos (coherente con la media de `+0,10 %`).
- **Colas pesadas (leptocúrtica):** existen sesiones atípicas más allá de `±5 %` o incluso `±10 %` (p. ej., jornadas de resultados corporativos o las caídas bruscas de abril de 2025).

### Cómo justificarlo en el informe
> *"Dado que Power BI no incluye un visual nativo de histograma, se discretiza la variable continua `Retorno_Diario_Pct` en intervalos fijos de 0,5 puntos porcentuales y se representa su frecuencia con un gráfico de columnas. Este visual es el idóneo para examinar la distribución de una variable continua: muestra una fuerte concentración en torno al 0 % con ligera asimetría positiva y colas largas que reflejan jornadas puntuales de alta volatilidad."*

</details>

---

## Ej7 (★★) — Dispersión / burbujas: Sentimiento vs Retorno por sector + Pearson

**Enunciado:** Analiza si los sectores con mayor sentimiento medio obtienen también mayor retorno medio, añadiendo la volatilidad media (`VolatilidadMedia`) como tercera variable mediante el tamaño de cada punto. Completa el análisis creando una medida DAX con el **coeficiente de correlación de Pearson** entre sentimiento y retorno y muéstrala en una tarjeta junto al gráfico.

<details>
<summary>Pasos esperados (pista)</summary>

1. Crea la medida `VolatilidadMedia = AVERAGE(hechos[Rango_Dia_Pct])`.
2. Inserta un **Gráfico de dispersión**: `dim_sector[Sector]` en **Valores**, `[Sentimiento medio]` en **Eje X**, `[Retorno medio %]` en **Eje Y**, `[VolatilidadMedia]` en **Tamaño**.
3. Activa las **Etiquetas de categoría** y añade líneas de referencia (promedio en X e Y o constantes en `X = 50` y `Y = 0`).
4. Crea la medida de Pearson con `VAR` + `SUMX` (a nivel de observaciones o a nivel de los 11 sectores usando `VALUES(dim_sector[Sector])`).

</details>

<details>
<summary>Solución completa</summary>

### Fórmulas DAX
```dax
VolatilidadMedia = AVERAGE(hechos[Rango_Dia_Pct])
```
*(Formato: decimal `0.00`).*

Correlación de Pearson **entre los 11 sectores** (exactamente la que refleja la nube de 11 burbujas del gráfico):
```dax
Correlacion Sectores (r) =
VAR TablaSectores =
    FILTER(
        VALUES(dim_sector[Sector]),
        NOT ISBLANK([Sentimiento medio]) && NOT ISBLANK([Retorno medio %])
    )
VAR MediaX = AVERAGEX(TablaSectores, [Sentimiento medio])
VAR MediaY = AVERAGEX(TablaSectores, [Retorno medio %])
VAR Num = SUMX(TablaSectores, ([Sentimiento medio] - MediaX) * ([Retorno medio %] - MediaY))
VAR DenX = SUMX(TablaSectores, ([Sentimiento medio] - MediaX) ^ 2)
VAR DenY = SUMX(TablaSectores, ([Retorno medio %] - MediaY) ^ 2)
RETURN
DIVIDE(Num, SQRT(DenX * DenY))
```
*(Si el enunciado pidiese la correlación día a día sobre las 19 152 filas, usa la fórmula 24 de la guía iterando sobre `hechos`.)*

### Pasos exactos en Power BI Desktop
1. Inserta un **Gráfico de dispersión**.
2. Asigna los campos:
   - **Valores:** `dim_sector[Sector]` (un punto por sector).
   - **Eje X:** `[Sentimiento medio]`.
   - **Eje Y:** `[Retorno medio %]`.
   - **Tamaño:** `[VolatilidadMedia]`.
   - *(Opcional)* **Leyenda:** `dim_sector[Sector]` si quieres un color distinto por sector (o déjalo vacío para mantener un único color de tema y no saturar).
3. **Formato → Etiquetas de categoría → Activado** (para leer el nombre de cada sector al lado de su burbuja).
4. **Análisis:** añade una **Línea constante en eje X** en `50` (sentimiento neutro) y una **Línea constante en eje Y** en `0` (retorno nulo), dividiendo el plano en cuatro cuadrantes.
5. Coloca una **Tarjeta** pequeña al lado con `[Correlacion Sectores (r)]` (formato `0.00`).
6. Con **Editar interacciones**, desactiva el filtro desde el segmentador de `Ticker` (`⊘`) si está en la misma página.

### Qué debería verse
- Los 3 sectores con sentimiento `< 50` (**Consumer Defensive** `49,01`, **Real Estate** `49,12`, **Communication Services** `49,65`) tienen retorno nulo o negativo (`0,02 %`, `-0,01 %`, `-0,01 %`).
- Todos los sectores con sentimiento `> 50` tienen retorno positivo, liderados por **Energy** (`0,22 %`), **Financial Services** (`0,18 %`), **Basic Materials** (`0,16 %`) y **Technology** (`0,15 %`).
- La burbuja más grande (mayor volatilidad) es **Technology** (`2,81 %`) y la más pequeña **Communication Services** (`1,85 %`).
- La correlación entre los 11 sectores es **positiva moderada** (aunque el rango de sentimiento es estrecho: 49,0 a 51,2, y por encima de 50 hay dispersión).

### Cómo justificarlo en el informe
> *"Se elige un gráfico de dispersión con burbujas para estudiar simultáneamente la relación entre sentimiento (eje X) y retorno (eje Y), incorporando la volatilidad media como tercera variable a través del tamaño. Las líneas de referencia en 50 (sentimiento neutro) y 0 % dividen el plano en cuadrantes y muestran que ningún sector por debajo de 50 supera el 0,02 % de retorno, aunque por encima de 50 la relación es positiva débil con excepciones como Healthcare y Energy."*

</details>

---

## Ej8 (★★) — Ranking Top 5 empresas por retorno y peso en volumen

**Enunciado:** Muestra las **5 empresas más rentables** del IBEX-35 en un gráfico de barras horizontales ordenadas de mayor a menor. Además, construye una tabla resumen con todas las empresas que muestre su posición en el ranking (`RANKX`), su `[Retorno medio %]`, su `[Volumen Total]` y su `% Volumen sobre Total`.

<details>
<summary>Pasos esperados (pista)</summary>

1. Crea las medidas `[Volumen Total]`, `[% Volumen sobre Total]` (con `DIVIDE` y `ALL(dim_empresa)`) y `[Ranking Retorno Empresa]` (con `RANKX` y `ALLSELECTED`).
2. Para el gráfico Top 5: **Gráfico de barras agrupadas** con `dim_empresa[Nombre]` (o `Ticker`) en Eje Y y `[Retorno medio %]` en Eje X, y en el panel **Filtros → Filtros de este objeto visual** aplica **Tipo de filtro: Top N → Superior 5 → Por valor `[Retorno medio %]`**.
3. Para la tabla completa: usa una **Tabla** con `Ticker`, `Nombre`, `Sector`, `[Ranking Retorno Empresa]`, `[Retorno medio %]` y `[% Volumen sobre Total]`.

</details>

<details>
<summary>Solución completa</summary>

### Fórmulas DAX
```dax
Volumen Total = SUM(hechos[Volume])
```
```dax
% Volumen sobre Total =
DIVIDE(
    [Volumen Total],
    CALCULATE([Volumen Total], ALL(dim_empresa), ALL(dim_sector))
)
```
*(Formato: Porcentaje `0.00 %`.)*

```dax
Ranking Retorno Empresa =
IF(
    HASONEVALUE(dim_empresa[Ticker]),
    RANKX(
        ALLSELECTED(dim_empresa[Ticker]),
        [Retorno medio %],
        ,
        DESC,
        DENSE
    )
)
```
*(Formato: Número entero `0`.)*

### Pasos exactos en Power BI Desktop
1. **Gráfico Top 5 (vía panel de filtros — la más rápida en examen):**
   - Inserta un **Gráfico de barras agrupadas** (horizontales).
   - **Eje Y:** `dim_empresa[Ticker]` (o `Nombre`).
   - **Eje X:** `[Retorno medio %]`.
   - En el panel **Filtros → Filtros de este objeto visual**, despliega `Ticker` → **Tipo de filtro: `Top N`** → **Mostrar elementos:** `Superior` `5` → arrastra `[Retorno medio %]` a **Por valor** → **Aplicar filtro**.
   - Activa **Etiquetas de datos** y ordena descendentemente por `[Retorno medio %]`.
2. **Tabla completa con ranking DAX:**
   - Inserta un visual **Tabla** con `dim_empresa[Ticker]`, `dim_empresa[Sector]`, `[Ranking Retorno Empresa]`, `[Retorno medio %]` y `[% Volumen sobre Total]`.
   - Haz clic en la cabecera **`Ranking Retorno Empresa`** para ordenar del 1 al 36.
   - Comprueba que la fila **Total** de la tabla deja en blanco el ranking (gracias a `HASONEVALUE`) y muestra `100,00 %` en `% Volumen sobre Total`.

### Qué debería verse
- En el Top 5 lideran **Indra (`IDR.MC`, ~0,29 %)**, **Unicaja (`UNI.MC`, ~0,25 %)**, **Repsol (`REP.MC`, ~0,22 %)** y los grandes bancos (**BBVA, Santander, CaixaBank, Sabadell**, ~0,19 %), junto a **ArcelorMittal** (~0,19 %).
- Si filtras un sector en un segmentador, `ALLSELECTED` hace que el ranking se recalcule de `1` a `N` dentro de ese sector, mientras `% Volumen sobre Total` (con `ALL`) sigue midiendo el peso frente al IBEX completo.

### Cómo justificarlo en el informe
> *"Se emplea un gráfico de barras horizontales con filtro Top N para destacar a las cinco compañías líderes en rentabilidad diaria, ya que la orientación horizontal mejora la legibilidad de los nombres y el orden descendente permite leer el ranking de arriba abajo. La tabla adjunta incorpora `RANKX` con `ALLSELECTED` para recalcular posiciones de forma dinámica al filtrar por sector y `ALL` para conservar el peso real de cada empresa sobre el volumen total del índice."*

</details>

---

## Ej9 (★★) — Inteligencia de tiempo: `TOTALYTD` y `SAMEPERIODLASTYEAR`

**Enunciado:** Calcula el **volumen acumulado en lo que va de año (`Volumen YTD`)** y el **volumen del mismo periodo del año anterior (`Volumen Ano Anterior`)**, y represéntalos por mes en un gráfico de líneas comparativo. Recuerda resolver correctamente el requisito de fechas continuas de las funciones de Time Intelligence de DAX.

<details>
<summary>Pasos esperados (pista)</summary>

1. `dim_fecha` solo contiene los 532 días hábiles de bolsa (tiene huecos en fines de semana y festivos), lo que rompe o falsea `SAMEPERIODLASTYEAR` y `TOTALYTD`.
2. Crea una tabla calculada `Calendario` continua con `CALENDAR(...)` en **Modelado → Nueva tabla**.
3. En la Vista de modelo, sustituye la relación de fecha para conectar `hechos[Date]` (`*`) → `Calendario[Date]` (`1`) y marca `Calendario` como **Tabla de fechas**.
4. Define `Volumen YTD` con `TOTALYTD` y `Volumen Ano Anterior` con `CALCULATE` + `SAMEPERIODLASTYEAR`.

</details>

<details>
<summary>Solución completa</summary>

### Fórmulas DAX
**1. Tabla calculada continua** (**Modelado → Nueva tabla**):
```dax
Calendario =
ADDCOLUMNS(
    CALENDAR(
        DATE(YEAR(MIN(hechos[Date])), 1, 1),
        DATE(YEAR(MAX(hechos[Date])), 12, 31)
    ),
    "Anio", YEAR([Date]),
    "Trimestre", "T" & QUARTER([Date]),
    "Mes", MONTH([Date]),
    "NombreMes", FORMAT([Date], "mmmm"),
    "AnioMes", FORMAT([Date], "yyyy-MM"),
    "DiaSemanaNum", WEEKDAY([Date], 2),
    "DiaSemana", FORMAT([Date], "dddd")
)
```

**2. Medidas de Time Intelligence** (en `hechos`):
```dax
Volumen YTD = TOTALYTD([Volumen Total], Calendario[Date])
```
```dax
Volumen Ano Anterior =
CALCULATE(
    [Volumen Total],
    SAMEPERIODLASTYEAR(Calendario[Date])
)
```
```dax
Var % YoY Volumen =
VAR Actual = [Volumen Total]
VAR Anterior = [Volumen Ano Anterior]
RETURN
IF(NOT ISBLANK(Anterior), DIVIDE(Actual - Anterior, Anterior))
```
*(Formato: `Volumen YTD` y `Volumen Ano Anterior` en `#,0`; `Var % YoY Volumen` en Porcentaje `+0.0 %;-0.0 %;0.0 %`.)*

### Pasos exactos en Power BI Desktop
1. En **Vista de modelo**: elimina (o desactiva) la relación `hechos[Date] → dim_fecha[Date]` y crea la relación activa **`hechos[Date]` (`*`) → `Calendario[Date]` (`1`)** con dirección **Única**.
2. Selecciona `Calendario` → **Herramientas de tablas → Marcar como tabla de fechas** → columna `Date` → **Guardar**.
3. Ordena `Calendario[NombreMes]` por `Calendario[Mes]` y `Calendario[DiaSemana]` por `Calendario[DiaSemanaNum]`.
4. Inserta una **Tabla** o **Gráfico de líneas**:
   - **Eje X:** `Calendario[AnioMes]` (ordenado ascendentemente).
   - **Eje Y:** `[Volumen Total]` y `[Volumen Ano Anterior]` (o `[Volumen YTD]` en un segundo gráfico de líneas para ver el reinicio cada 1 de enero).

### Qué debería verse
- `Volumen YTD` crece mes a mes durante 2024 (oct–dic), se **reinicia en enero de 2025**, vuelve a crecer hasta diciembre de 2025 y se **reinicia de nuevo en enero de 2026**.
- `Volumen Ano Anterior` aparece en blanco entre octubre 2024 y septiembre 2025 (no había datos un año antes), y a partir de **octubre 2025** muestra el valor exacto del mismo mes de 2024 para la comparación interanual (YoY).

### Cómo justificarlo en el informe
> *"Las funciones de inteligencia de tiempo de DAX (`TOTALYTD`, `SAMEPERIODLASTYEAR`) requieren una tabla de fechas continua sin huecos; dado que `dim_fecha` exportada desde Spark solo contiene sesiones hábiles, se genera la tabla `Calendario` con `CALENDAR` y se marca oficialmente como tabla de fechas. Esto permite visualizar tanto el volumen acumulado anual (con reinicio automático cada enero) como la comparativa interanual a partir de octubre de 2025."*

</details>

---

## Ej10 (★★) — Variación porcentual mensual (`DATEADD`)

**Enunciado:** Crea las medidas necesarias para calcular la **variación porcentual mes a mes (MoM %)** del precio medio de cierre de la empresa seleccionada (`Var % Mensual Close`) y del volumen negociado (`Var % Mensual Volumen`). Represéntalo en un gráfico combinado o de columnas con formato condicional por signo (verde si sube, rojo si baja).

<details>
<summary>Pasos esperados (pista)</summary>

1. Usa `Calendario` del Ej9 (tabla de fechas continua marcada como tal).
2. Define `Precio Medio = AVERAGE(hechos[Close])` y `Precio Mes Anterior = CALCULATE([Precio Medio], DATEADD(Calendario[Date], -1, MONTH))`.
3. Calcula `DIVIDE(Actual - Anterior, Anterior)` protegiendo los meses sin dato previo con `IF(NOT ISBLANK(Anterior), ...)`.
4. Grafica por `Calendario[AnioMes]` con un segmentador de `Ticker` en selección única y aplica color condicional en las barras (`< 0` rojo, `>= 0` verde).

</details>

<details>
<summary>Solución completa</summary>

### Fórmulas DAX
```dax
Precio Medio = AVERAGE(hechos[Close])
```
```dax
Var % Mensual Close =
VAR Actual = [Precio Medio]
VAR MesAnterior =
    CALCULATE(
        [Precio Medio],
        DATEADD(Calendario[Date], -1, MONTH)
    )
RETURN
IF(
    NOT ISBLANK(Actual) && NOT ISBLANK(MesAnterior),
    DIVIDE(Actual - MesAnterior, MesAnterior)
)
```
```dax
Var % Mensual Volumen =
VAR Actual = [Volumen Total]
VAR MesAnterior =
    CALCULATE(
        [Volumen Total],
        DATEADD(Calendario[Date], -1, MONTH)
    )
RETURN
IF(
    NOT ISBLANK(Actual) && NOT ISBLANK(MesAnterior),
    DIVIDE(Actual - MesAnterior, MesAnterior)
)
```
*(Formato de ambas: Porcentaje `+0.0 %;-0.0 %;0.0 %`.)*

### Pasos exactos en Power BI Desktop
1. Añade un **Segmentador** de `dim_empresa[Ticker]` en **Selección única** (selecciona p. ej. `IDR.MC` o `TEF.MC`).
2. Inserta un **Gráfico de columnas agrupadas**:
   - **Eje X:** `Calendario[AnioMes]` (ordenado ascendentemente).
   - **Eje Y:** `[Var % Mensual Close]`.
3. **Color condicional por signo:**
   - **Formato → Columnas → Color → botón `fx`**.
   - **Estilo de formato:** *Reglas*.
   - **En qué campo:** `[Var % Mensual Close]`.
   - Regla 1: si el valor es `>= 0` (Número) y `< 100` (Número) → color verde (`#37A794`).
   - Regla 2: si el valor es `>= -100` (Número) y `< 0` (Número) → color rojo (`#DD6B7F`).
   - Pulsa **Aceptar**.
4. Activa **Etiquetas de datos** y una **Línea constante en eje Y = `0`**.

### Qué debería verse
- El primer mes (`2024-10`) no muestra barra (porque `MesAnterior` es `BLANK()`), evitando un falso `+100 %`.
- Para **`TEF.MC`** destaca una barra roja pronunciada entre octubre y noviembre de 2025 (caída brusca desde ~4,6 € por debajo de 3,7 €).
- Para **`IDR.MC`** predominan barras verdes fuertes a partir de marzo de 2025.

### Cómo justificarlo en el informe
> *"Se utiliza `DATEADD(Calendario[Date], -1, MONTH)` combinado con `DIVIDE` para calcular la tasa de variación mensual sin errores de división por cero ni falsos picos en el primer mes. El gráfico de columnas con color condicional por signo permite identificar de inmediato los meses de expansión y contracción de la cotización."*

</details>

---

## Ej11 (★★) — Matriz `Sector × Mes` con mapa de calor y etiqueta `SWITCH`

**Enunciado:** Construye una **Matriz** que cruce `dim_sector[Sector]` en filas y los meses del año (`dim_fecha[Mes]` o `Calendario[AnioMes]`) en columnas, mostrando `[Retorno medio %]` con un **mapa de calor** en degradado centrado en `0`. Añade aparte un gráfico circular (o barras) con la distribución de sesiones según una columna calculada `Tipo_Sesion` creada con `SWITCH`.

<details>
<summary>Pasos esperados (pista)</summary>

1. Inserta una **Matriz**: Filas `dim_sector[Sector]`, Columnas `dim_fecha[Mes]` (o `Calendario[AnioMes]`), Valores `[Retorno medio %]`.
2. Activa el degradado en **Formato → Elementos de celda → Color de fondo → `fx`** con valor central personalizado en `0`.
3. Crea la columna calculada `Tipo_Sesion` en `hechos` con `SWITCH(TRUE(), ...)` clasificando en 4-5 categorías (p. ej. fuerte caída, caída, subida, fuerte subida).
4. Represéntala en un gráfico de barras o circular justificando si procede o no usar tarta.

</details>

<details>
<summary>Solución completa</summary>

### Fórmula DAX (columna calculada en `hechos`)
```dax
Tipo_Sesion =
SWITCH(
    TRUE(),
    ISBLANK(hechos[Retorno_Diario_Pct]), "Sin dato",
    hechos[Retorno_Diario_Pct] > 1.5, "Fuerte subida (>1,5%)",
    hechos[Retorno_Diario_Pct] > 0, "Subida moderada",
    hechos[Retorno_Diario_Pct] < -1.5, "Fuerte caida (<-1,5%)",
    "Caida o plana"
)
```
Medida auxiliar para el reparto porcentual:
```dax
% Sesiones =
DIVIDE(
    COUNTROWS(hechos),
    CALCULATE(COUNTROWS(hechos), ALLSELECTED(hechos[Tipo_Sesion]))
)
```
*(Formato: Porcentaje `0.0 %`.)*

### Pasos exactos en Power BI Desktop
1. **Matriz con mapa de calor:**
   - Inserta el visual **Matriz**.
   - **Filas:** `dim_sector[Sector]`.
   - **Columnas:** `dim_fecha[Mes]` (si quieres estacionalidad de 1 a 12) o `Calendario[AnioMes]` (si quieres la cronología mes a mes).
   - **Valores:** `[Retorno medio %]`.
   - **Formato → Elementos de celda → Color de fondo → Activado → `fx`**:
     - **Estilo de formato:** *Degradado*.
     - **Mínimo:** valor más bajo → rojo suave (`#E57373`).
     - Marca **Agregar un color medio** → **Personalizado: `0`** → blanco (`#FFFFFF`).
     - **Máximo:** valor más alto → azul/verde (`#3257A8` o `#37A794`) → **Aceptar**.
2. **Gráfico de `Tipo_Sesion`:**
   - Como son solo **4 categorías útiles** (excluyendo `"Sin dato"` en el panel de Filtros del visual), aquí **sí es aceptable** un **Gráfico de anillos** o **barras horizontales**:
     - **Leyenda:** `hechos[Tipo_Sesion]`.
     - **Valores:** `[Total Registros]` (y en etiquetas mostrar categoría + porcentaje).
     - En **Filtros de este objeto visual**, desmarca `"Sin dato"`.

### Qué debería verse
- En la matriz, las celdas negativas se tiñen de rojo y las positivas de azul/verde, haciendo saltar a la vista meses bajistas globales (como **abril de 2025**) frente a meses fuertemente alcistas por sector (Energy, Financial Services, Technology).
- En `Tipo_Sesion`, las categorías `"Subida moderada"` y `"Caida o plana"` concentran la gran mayoría de sesiones (~70-80 %), mientras que las subidas y caídas fuertes (`|r| > 1,5 %`) forman las dos colas minoritarias.

### Cómo justificarlo en el informe
> *"La matriz con formato condicional divergente centrado en cero actúa como mapa de calor, permitiendo detectar simultáneamente qué sectores destacan y en qué meses se concentran las caídas generalizadas sin perder el dato exacto en cada celda. Para `Tipo_Sesion` se clasifican las jornadas con `SWITCH(TRUE(), ...)` en cuatro categorías mutuamente excluyentes; al ser pocas categorías bien diferenciadas, el gráfico de anillos (o barras) muestra con claridad el predominio de jornadas moderadas frente a los episodios extremos."*

</details>

---

## Ej12 (★★★) — Retorno acumulado compuesto (`PRODUCTX`) y exceso vs IBEX

**Enunciado:** La suma de retornos diarios no equivale al retorno acumulado real. Crea una medida **`Retorno Acumulado %`** que componga geométricamente los retornos diarios con `PRODUCTX`, una medida **`Retorno Medio IBEX`** que ignore los filtros de empresa y sector (`REMOVEFILTERS`), y **`Exceso Retorno vs IBEX`**. Muéstralas en una tabla comparativa por empresa junto a la media de su sector.

<details>
<summary>Pasos esperados (pista)</summary>

1. Usa `PRODUCTX(FILTER(hechos, NOT ISBLANK(hechos[Retorno_Diario_Pct])), 1 + hechos[Retorno_Diario_Pct] / 100) - 1`. Recuerda protegerla con `HASONEVALUE(dim_empresa[Ticker])` para que en la fila Total no multiplique retornos de 36 empresas distintas.
2. Usa `CALCULATE([Retorno medio %], REMOVEFILTERS(dim_empresa), REMOVEFILTERS(dim_sector))` para la referencia global.
3. Usa `CALCULATE([Retorno medio %], REMOVEFILTERS(dim_empresa))` (si la tabla agrupa por empresa y tiene su sector en contexto) o busca el sector de la empresa para calcular la media sectorial.

</details>

<details>
<summary>Solución completa</summary>

### Fórmulas DAX
```dax
Retorno Acumulado % =
IF(
    HASONEVALUE(dim_empresa[Ticker]),
    PRODUCTX(
        FILTER(hechos, NOT ISBLANK(hechos[Retorno_Diario_Pct])),
        1 + hechos[Retorno_Diario_Pct] / 100
    ) - 1
)
```
*(Formato: Porcentaje `+0.0 %;-0.0 %;0.0 %`. `HASONEVALUE` evita un número astronómico sin sentido en el Total de la tabla.)*

```dax
Retorno Medio IBEX =
CALCULATE(
    [Retorno medio %],
    REMOVEFILTERS(dim_empresa),
    REMOVEFILTERS(dim_sector)
)
```
```dax
Exceso Retorno vs IBEX = [Retorno medio %] - [Retorno Medio IBEX]
```
```dax
Retorno Medio de su Sector =
VAR SectorActual = SELECTEDVALUE(dim_empresa[Sector])
RETURN
IF(
    NOT ISBLANK(SectorActual),
    CALCULATE(
        [Retorno medio %],
        REMOVEFILTERS(dim_empresa),
        dim_sector[Sector] = SectorActual
    )
)
```

### Pasos exactos en Power BI Desktop
1. Crea las 4 medidas anteriores en la tabla `hechos`.
2. Inserta una **Tabla** con columnas:
   - `dim_empresa[Ticker]`
   - `dim_empresa[Sector]`
   - `[Retorno medio %]`
   - `[Retorno Medio de su Sector]`
   - `[Retorno Medio IBEX]`
   - `[Exceso Retorno vs IBEX]`
   - `[Retorno Acumulado %]`
3. Ordena la tabla descendentemente por `[Retorno Acumulado %]`.
4. Aplica **Elementos de celda → Color de fuente** (o **Iconos**) en `[Exceso Retorno vs IBEX]` para distinguir verde (`> 0`, bate al IBEX) de rojo (`< 0`, por debajo del IBEX).

### Qué debería verse
- **`IDR.MC` (Indra):** `[Retorno medio %]` ≈ `0,29`, `[Retorno Medio IBEX]` = `0,10`, `[Exceso Retorno vs IBEX]` ≈ `+0,19`, `[Retorno Acumulado %]` ≈ **`+287,6 %`** (nota: la suma simple de retornos daría una cifra distinta al producto compuesto por el efecto capitalización y la volatilidad).
- **`TEF.MC` (Telefónica):** `[Exceso Retorno vs IBEX]` negativo y `[Retorno Acumulado %]` ≈ **`-23,2 %`**.
- En la fila **Total**, `[Retorno Acumulado %]` queda limpia en blanco gracias a `HASONEVALUE`.

### Cómo justificarlo en el informe
> *"Se utiliza el iterador `PRODUCTX` para componer geométricamente los retornos diarios ($\prod (1+r_t) - 1$), evitando el error financiero de sumar porcentajes. Mediante `REMOVEFILTERS` sobre `dim_empresa` y `dim_sector` se mantiene fija la referencia del IBEX completo (0,10 % diario) mientras se respeta cualquier filtro de fechas, permitiendo evaluar qué compañías baten tanto al índice como a la media de su propio sector."*

</details>

---

## Ej13 (★★★) — Dashboard completo de una página (diseño, tema y narrativa)

**Enunciado:** Diseña un dashboard completo de **una sola página** que sintetice el estado del IBEX-35 y permita pasar de lo general (índice completo) a lo concreto (empresa y sector) sin saturar el lienzo. Aplica un tema personalizado (`Vista → Temas`), configura correctamente todas las interacciones y redacta la justificación de la distribución elegida.

<details>
<summary>Pasos esperados (pista)</summary>

1. Planifica la rejilla antes de colocar gráficos: **banda superior** (tarjetas KPI), **columna izquierda** (segmentadores), **bloque central** (línea de precio + barras efecto viernes), **bloque derecho** (burbujas por sector o Top 5).
2. Configura un tema coherente (1 color principal + 1 secundario de contraste, fondo neutro suave).
3. Edita las interacciones para que el segmentador de `Ticker` solo filtre el gráfico de precio, mientras el segmentador de `Fecha`/`Anio` filtra toda la página.
4. Revisa títulos claros con unidades y valida que no hay barras de desplazamiento innecesarias ni texto cortado.

</details>

<details>
<summary>Solución completa</summary>

### Distribución recomendada del lienzo (16:9)

```text
+-----------------------------------------------------------------------------+
| [TARJETA NUEVA]  Empresas: 36 | Sesiones: 532 | Retorno: 0,10 | Sent: 50,39 |
+----------------+----------------------------------+-------------------------+
| SEGMENTADORES  | EVOLUCIÓN DEL PRECIO (€)         | SECTORES: SENTIMIENTO   |
|                | [Gráfico de líneas + tendencia]  | vs RETORNO (BURBUJAS)   |
| Ticker         | Close (Promedio) por Date        | X: Sentimiento medio    |
| (Sel. única)   |                                  | Y: Retorno medio %      |
|                +----------------------------------+ Tamaño: VolatilidadMedia|
| Año / Mes      | EFECTO VIERNES (% RETORNO)       | + Líneas en X=50, Y=0   |
| (Filtra todo)  | [Columnas Lun → Vie]             |                         |
+----------------+----------------------------------+-------------------------+
```

### Pasos exactos en Power BI Desktop
1. **Aplicar tema personalizado:**
   - **Vista → Temas → Personalizar el tema actual** (o **Examinar temas** cargando `powerbi/Tema.json`):
     - Color 1 (principal): `#3257A8` (azul sobrio).
     - Color 2 (acento/contraste): `#37A794` (verde).
     - Tipografía: `Trebuchet MS` o `Segoe UI`.
     - Fondo de página: gris muy claro (`#FAFAFA`), visuales con fondo suave, borde fino redondeado (`8-9 px`) y sombra ligera.
2. **Colocar los 6 visuales** respetando alineación y márgenes uniformes (usa **Formato → Alinear** y **Distribuir horizontal/verticalmente**).
3. **Configurar interacciones:**
   - Selecciona el segmentador de **`Ticker`** → **Formato → Editar interacciones**:
     - Tarjeta KPI superior → **`⊘` (Ninguno)**
     - Gráfico de líneas (`Close`) → **Filtrar**
     - Columnas Efecto viernes → **`⊘` (Ninguno)** (o dejarlo en *Filtrar* solo si quieres estudiar el efecto viernes de esa empresa concreta, documentándolo!)
     - Burbujas por sector → **`⊘` (Ninguno)**
   - Selecciona el segmentador de **`Anio` / `Date`** → comprueba que **filtra todos los visuales** de la página.
4. **Pulir títulos y formato:** reemplaza los títulos automáticos por frases cortas con unidades:
   - `"Evolución del precio de cierre (€) — Empresa seleccionada"`
   - `"Retorno medio diario (%) por día de la semana (IBEX)"`
   - `"Sentimiento frente a retorno medio por sector (tamaño = volatilidad %)"`

### Qué debería verse
Una página limpia, sin scroll en los gráficos, legible a primera vista: arriba los 4 KPIs globales, a la izquierda los controles, en el centro la evolución temporal y el calendario, y a la derecha el mapa sectorial. Cambiar de `IDR.MC` a `TEF.MC` actualiza al instante el gráfico de líneas sin romper ni el panorama global ni las 11 burbujas sectoriales.

### Cómo justificarlo en el informe
> *"El dashboard se organiza siguiendo una jerarquía de lectura natural de arriba abajo y de izquierda a derecha (de lo general a lo concreto): la banda superior ofrece el contexto global mediante tarjetas KPI; la columna izquierda concentra los segmentadores para controlar la vista sin estorbar a los gráficos; el bloque central combina la serie temporal del precio (con línea de tendencia) y el análisis semanal; y la derecha sintetiza en un único gráfico multidimensional la relación sentimiento-retorno-volatilidad por sector. Se utiliza un tema de un único color principal (`#3257A8`) con fondos suaves para evitar ruido visual y se han restringido las interacciones del selector de empresa para que no distorsione las métricas globales del índice."*

</details>

---

## Ej14 (★★★) — Visualizar resultados de clustering (KMeans / GMM) en Power BI

**Enunciado:** Tras entrenar en Spark MLlib un modelo de **KMeans** (o **GaussianMixture**) sobre las sesiones de BBVA (`Open`, `Close` — o sobre empresas con `Retorno`, `Volatilidad`, `Sentimiento`), exporta las predicciones a Parquet de forma compatible con Power BI y construye una página de análisis de clústeres que incluya: (1) dispersión coloreada por clúster, (2) reparto de tamaño por clúster y (3) tabla de perfil de centroides en escala original.

<details>
<summary>Pasos esperados (pista)</summary>

1. **En Spark:** antes de exportar a Parquet, elimina las columnas `VectorUDT` (`features`, `scaled_features`, `probability`) porque Power BI no las lee. Si es GMM, extrae antes `prob_cluster` escalar con `vector_to_array`. Exporta con `.coalesce(1)`.
2. **En Power BI:** importa la carpeta con el conector **Carpeta** → filtra `.parquet` → combinar → cambia `prediction` a tipo **Texto** (para que sea categoría discreta y no se sume).
3. Crea un **Gráfico de dispersión** con `Open` en X (No resumir), `Close` en Y (No resumir), `Date` en **Valores** (crucial para ver todos los puntos y no un punto único por clúster) y `prediction` en **Leyenda**.
4. Crea una **Tabla** con `prediction` en filas y las medias de cada variable + `COUNTROWS` + `% del total` para perfilar los clústeres.

</details>

<details>
<summary>Solución completa</summary>

### Paso 0 — Exportar correctamente desde PySpark
```python
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

# Si es KMeans: selecciona solo columnas escalares (NUNCA features ni scaled_features)
cols_kmeans = ["Ticker", "Date", "Open", "Close", "Retorno_Diario_Pct", "Rango_Dia_Pct", "Volume", "prediction"]
(predictions
    .select(*[c for c in cols_kmeans if c in predictions.columns])
    .coalesce(1)
    .write.mode("overwrite")
    .parquet("data/export/ml/kmeans_bbva"))

# Si es GMM: extrae primero la probabilidad del cluster asignado antes de hacer drop
# predictions_gmm = (predictions
#     .withColumn("prob_arr", vector_to_array("probability"))
#     .withColumn("prob_cluster", F.expr("prob_arr[prediction]"))
#     .drop("features", "scaled_features", "probability", "prob_arr"))
```

### Pasos exactos en Power BI Desktop
1. **Importar:** **Obtener datos → Carpeta** → `...\data\export\ml\kmeans_bbva` → **Transformar datos** → filtrar `Extension = ".parquet"` → **Combinar archivos** → quitar `Source.Name` → **cambiar el tipo de `prediction` a Texto** (`ABC`) → renombrar consulta a `clusters_bbva` → **Cerrar y aplicar**.
2. **Medidas DAX (en `clusters_bbva`):**
   ```dax
   Sesiones Cluster = COUNTROWS(clusters_bbva)
   ```
   ```dax
   % Sesiones Cluster =
   DIVIDE(
       [Sesiones Cluster],
       CALCULATE([Sesiones Cluster], ALL(clusters_bbva))
   )
   ```
   ```dax
   Open Medio = AVERAGE(clusters_bbva[Open])
   Close Medio = AVERAGE(clusters_bbva[Close])
   Volatilidad Cluster % = AVERAGE(clusters_bbva[Rango_Dia_Pct])
   ```
   *(Si es GMM, añade `Certeza Media GMM = AVERAGE(clusters_bbva[prob_cluster])` con formato `0.0 %`.)*
3. **Visual 1 — Dispersión de clústeres:**
   - Inserta un **Gráfico de dispersión**.
   - **Valores:** `clusters_bbva[Date]` (imprescindible para que pinte cada sesión individual y no un único punto agregado).
   - **Eje X:** `clusters_bbva[Open]` (clic en `▾` → **No resumir**).
   - **Eje Y:** `clusters_bbva[Close]` (clic en `▾` → **No resumir**).
   - **Leyenda:** `clusters_bbva[prediction]` (colorea cada clúster con un color distinto).
4. **Visual 2 — Reparto por clúster:**
   - **Gráfico de barras agrupadas** (o tarjetas) con `clusters_bbva[prediction]` en Eje y `[Sesiones Cluster]` + `[% Sesiones Cluster]` en Valores/Información sobre herramientas.
5. **Visual 3 — Tabla de perfil de clústeres (centroides reales):**
   - **Tabla** con `clusters_bbva[prediction]`, `[Sesiones Cluster]`, `[% Sesiones Cluster]`, `[Open Medio]`, `[Close Medio]`, `[Volatilidad Cluster %]` (y `[Certeza Media GMM]` si procede).
6. **Visual 4 (bonus) — Clústeres en el tiempo:**
   - **Gráfico de dispersión** o **columnas apiladas** con `Date` en el eje X, `Close` en Y y `prediction` en Leyenda para comprobar si los clústeres corresponden a regímenes temporales consecutivos de la cotización.

### Qué debería verse
- En la dispersión `Open` frente a `Close`, las ~532 sesiones de BBVA se alinean cerca de la diagonal `Open ≈ Close` separadas claramente en `k` franjas de color bien diferenciadas (niveles bajo, medio y alto de precio si no se normalizó por retorno, o regímenes de actividad si se usaron retornos/volatilidad).
- La tabla de perfil muestra exactamente cuántos días cae en cada grupo y cuál es el `Open Medio` y `Close Medio` de cada clúster, permitiendo ponerles un nombre de negocio.
- Si es GMM, la columna `Certeza Media GMM` permite detectar si los puntos frontera tienen probabilidades bajas (~0,55) frente a los núcleos (~0,95).

### Cómo justificarlo en el informe
> *"Antes de exportar a Power BI se eliminan las columnas vectoriales de Spark MLlib (`features`, `scaled_features`) y se convierte `prediction` a tipo texto para tratar el clúster como categoría discreta. Se utiliza un diagrama de dispersión con las variables de entrada en los ejes, `Date` como detalle y `prediction` en la leyenda para verificar visualmente la cohesión y separación de los grupos, complementado con una tabla de perfil con las medias en escala original que traduce cada etiqueta numérica a un régimen interpretable de mercado."*

</details>
