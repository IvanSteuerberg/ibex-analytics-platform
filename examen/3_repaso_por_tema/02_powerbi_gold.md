# Bloque 2 — Power BI sobre la capa Gold

Guía técnica de referencia para la parte de **Power BI Desktop** del examen práctico de MDAT (~25 % de la nota, ~30-35 minutos). Todos los nombres de menús corresponden a **Power BI Desktop en español** y los nombres de tablas y columnas están alineados con la capa gold del IBEX-35.

---

## 1. Papel de Power BI en la arquitectura y esquema de la capa gold

En la arquitectura **Medallion + MVC** del curso, Power BI ocupa exclusivamente la **capa de servicio** (*serving layer*):

- **No** lee ficheros crudos (`data/raw/`) ni aplica lógica de negocio pesada (limpieza, joins complejos o funciones ventana).
- **Solo** consume la capa **gold** exportada a Parquet (`data/export/gold/`).
- Si falta una columna derivada costosa (por ejemplo, un retorno con `lag()` o un día de la semana numérico), lo correcto es calcularla en PySpark al generar la gold y volver a exportar.

### Por qué exportar con `coalesce(1)` en Spark

Spark escribe un fichero `part-*.parquet` por cada partición del DataFrame, además de ficheros de control (`_SUCCESS` y `.crc`). Al exportar la gold:

```python
leer_delta(spark, GOLD_PATH_HECHO).coalesce(1).write.mode("overwrite").parquet(EXPORT_PATH_HECHO)
```

- `coalesce(1)` reduce las particiones a **1**, generando un único `part-00000-<uuid>.snappy.parquet` por carpeta.
- Power BI combina así un único fichero por tabla, lo que hace la carga más rápida y limpia.
- **Límite:** `coalesce(1)` concentra todo el DataFrame en un solo nodo/ejecutor. En tablas enormes provocaría un cuello de botella de memoria, pero nuestra gold ocupa ~1 MB y es totalmente válido.

### Modo *Import* frente a *DirectQuery*

| Modo | Cómo funciona | Ventaja | Inconveniente | Cuándo se usa en MDAT |
|---|---|---|---|---|
| **Import** | Copia los datos en memoria dentro del modelo de Power BI (motor VertiPaq, altamente comprimido). | Consultas instantáneas; soporta todo DAX y todo Power Query. | Si cambia la gold en disco, hay que pulsar **Inicio → Actualizar** para traer la versión nueva. | **Siempre con Parquet/CSV/Excel** (la capa gold del examen). |
| **DirectQuery** | No copia los datos; traduce cada clic del usuario en una consulta SQL en vivo contra la BD. | Datos en tiempo real sin recargar el modelo. | Más lento; restricciones en DAX/Power Query; **no aplica a ficheros Parquet**. | Bases de datos relacionales en vivo (p. ej., MySQL/PostgreSQL). |

### Esquema real de la capa gold del IBEX-35

En el proyecto de referencia (`data/export/gold/`), las cuatro carpetas y sus nombres tras renombrar en Power BI son:

| Carpeta en disco | Tabla en Power BI | Filas aprox. | Clave primaria (PK) / Foráneas (FK) | Columnas y tipos en Power BI |
|---|---|---:|---|---|
| `hecho_cotizacion` | `hechos` | 19 152 | **FK:** `Ticker`, `Date`, `Sector` | `Ticker` (Texto), `Date` (Fecha), `Sector` (Texto), `Open`, `High`, `Low`, `Close`, `Adj_Close`, `Dividends`, `Stock_Splits`, `Sentimiento`, `Rango_Dia_Pct`, `Variacion_Intradia_Pct`, `Retorno_Diario_Pct` (Número decimal), `Volume` (Número entero) |
| `dim_empresa` | `dim_empresa` | 36 | **PK:** `Ticker` | `Ticker`, `Nombre`, `Sector`, `Industria`, `Pais` (Texto), `MarketCap` (Número entero), `Beta`, `DividendYield`, `RecomendacionMedia` (Número decimal) |
| `dim_sector` | `dim_sector` | 11 | **PK:** `Sector` | `Sector` (Texto) |
| `dim_fecha` | `dim_fecha` | 532 | **PK:** `Date` | `Date` (Fecha), `Anio`, `Trimestre`, `Mes`, `Dia_Semana_Num` (Número entero), `Dia_Semana` (Texto: `Monday`..`Friday`) |

> **Cuidado con la escala de las columnas `*_Pct`:** en Spark se calcularon multiplicadas por 100:
> - `Retorno_Diario_Pct = (Adj_Close / lag(Adj_Close) - 1) * 100`
> - `Rango_Dia_Pct = (High - Low) / Open * 100`
> - `Variacion_Intradia_Pct = (Close - Open) / Open * 100`
>
> Es decir, un valor `0.10` ya significa **0,10 %** (no `0.001`). Si le aplicas el formato `%` de Power BI directamente a `AVERAGE(hechos[Retorno_Diario_Pct])`, Power BI multiplicará por 100 otra vez y mostrará **10,00 %**. Deja el formato como número decimal `0.00` (e indica `%` en el título/nombre de la medida) **o** divide por 100 dentro de la medida antes de aplicar formato porcentaje.

> **Cuidado con los nulos legítimos en `hechos`:** `Retorno_Diario_Pct` es nulo en la primera sesión de cada empresa (no existe cierre anterior) y `Sentimiento` puede ser nulo en días sin cobertura de sentimiento (`left join`). En DAX, `AVERAGE` ignora los `BLANK()` automáticamente, mientras que `COUNTROWS` cuenta todas las filas.

---

## 2. Conectar e importar datos (Power Query)

Power BI Desktop organiza el trabajo en tres vistas (barra vertical izquierda): **Vista de informe** (gráficos), **Vista de tabla** (datos fila a fila) y **Vista de modelo** (tablas y relaciones).

### 2.1. Flujo estándar con el conector *Carpeta* (recomendado en examen)

El conector **Carpeta** es obligatorio cuando Spark exporta directorios con ficheros `part-*.parquet` mezclados con `_SUCCESS` y `.crc`. Se repite **una vez por cada tabla** de la gold (`hecho_cotizacion`, `dim_empresa`, `dim_sector`, `dim_fecha`).

#### Paso a paso en la interfaz

1. **Abrir el conector:** en la pestaña **Inicio → Obtener datos → Más… → Archivo → Carpeta → Conectar**.
2. **Elegir carpeta:** pega o examina la ruta de la primera tabla (p. ej. `...\data\export\gold\hecho_cotizacion`) y pulsa **Aceptar**.
3. **Entrar en Power Query:** en la ventana de vista previa aparecen tres botones (*Combinar*, *Cargar*, *Transformar datos*). Pulsa siempre **Transformar datos**.
   - Nunca pulses **Cargar**: solo cargaría la lista de nombres de fichero, no el contenido.
   - Evita **Combinar y transformar** directamente: intentaría abrir también `_SUCCESS` y `.crc`, provocando un error de formato.
4. **Filtrar solo ficheros `.parquet`:** en la tabla de metadatos que abre el Editor de Power Query, despliega la flecha `▾` de la cabecera **`Extension`** → desmarca todo salvo **`.parquet`** → **Aceptar**.
   - En el panel derecho (**Pasos aplicados**) aparecerá *Filas filtradas*.
5. **Combinar archivos:** pulsa el icono de las **dos flechas hacia abajo (`⤓⤓`)** en la cabecera de la columna **`Content`**.
   - Se abre el diálogo *Combinar archivos* mostrando una vista previa del primer Parquet → pulsa **Aceptar**.
   - Power Query crea una función auxiliar automática (`Transformar archivo`) y apila el contenido de todos los `.parquet` en una sola tabla.
6. **Eliminar `Source.Name`:** clic derecho sobre la cabecera **`Source.Name`** (el nombre interno `part-00000-...parquet`, que no aporta información analítica) → **Quitar**.
7. **Revisar tipos de datos:** revisa el icono a la izquierda de cada cabecera (`ABC` texto, `123` entero, `1.2` decimal, calendario `Fecha`). Si alguno es incorrecto, haz clic en el icono y elige el tipo correcto:
   - `Date` → **Fecha**
   - `Volume`, `MarketCap`, `Anio`, `Trimestre`, `Mes`, `Dia_Semana_Num` → **Número entero**
   - `Open`, `High`, `Low`, `Close`, `Adj_Close`, `Dividends`, `Stock_Splits`, `Sentimiento`, `Rango_Dia_Pct`, `Variacion_Intradia_Pct`, `Retorno_Diario_Pct`, `Beta`, `DividendYield`, `RecomendacionMedia` → **Número decimal**
   - `Ticker`, `Nombre`, `Sector`, `Industria`, `Pais`, `Dia_Semana` → **Texto**
8. **Renombrar la consulta:** en el panel izquierdo (**Consultas**) o en el cuadro **Nombre** del panel derecho, cambia el nombre por uno limpio: `hechos`, `dim_empresa`, `dim_sector`, `dim_fecha`.
9. **Importar el resto de tablas sin salir de Power Query:** en la cinta superior del propio Editor de Power Query, pulsa **Inicio → Nuevo origen → Más… → Carpeta** y repite los pasos 2 a 8 para las otras tres carpetas.
10. **Cargar al modelo:** cuando las 4 consultas estén listas, pulsa **Inicio → Cerrar y aplicar**.

> **Truco:** comprueba en la parte inferior izquierda de Power Query o tras cargar en la **Vista de tabla** que los recuentos coinciden con Spark: `hechos` (19 152 filas), `dim_empresa` (36), `dim_sector` (11), `dim_fecha` (532).

### 2.2. Alternativa: conector *Parquet* directo

Si has exportado con `coalesce(1)`, también existe **Obtener datos → Más… → Archivo → Parquet**, que lee directamente un fichero `.parquet` concreto sin pasar por la lista de carpeta.

> **Cuidado:** ¿por qué preferir el conector **Carpeta** al conector **Parquet** directo? Porque cada vez que ejecutas Spark con `.mode("overwrite").parquet(...)`, Spark genera un **nuevo nombre de fichero con UUID aleatorio** (`part-00000-a3f1...snappy.parquet`). Si usaste el conector Parquet directo, al pulsar *Actualizar* en Power BI fallará porque el fichero antiguo ya no existe. Con **Carpeta + filtro `Extension = ".parquet"`**, la actualización funciona siempre aunque cambie el UUID o el número de particiones.

### 2.3. Parámetro `RutaGold` para evitar rutas fijas

Power BI no admite rutas relativas en el conector Carpeta. Si entregas el `.pbix` o cambias de ordenador, tendrías que editar 4 consultas (y sus 4 *Archivo de ejemplo*). La solución limpia es un **parámetro de Power Query**:

1. Dentro del Editor de Power Query: **Inicio → Administrar parámetros → Parámetro nuevo**.
2. Configura:
   - **Nombre:** `RutaGold`
   - **Descripción:** `Ruta de la carpeta export/gold`
   - **Tipo:** `Texto`
   - **Valor actual:** `C:\ruta\a\tu\proyecto\data\export\gold` (sin barra final).
3. En cada tabla (y en su consulta auxiliar `Archivo de ejemplo`, dentro del grupo *Consultas auxiliares*), abre **Inicio → Editor avanzado** y sustituye la ruta fija por la concatenación con `&`:

```powerquery
// Ejemplo en la consulta principal 'hechos' (lenguaje M)
let
    Origen = Folder.Files(RutaGold & "\hecho_cotizacion"),
    #"Filas filtradas" = Table.SelectRows(Origen, each ([Extension] = ".parquet")),
    // ... resto de pasos generados por Combinar archivos ...
    #"Columnas quitadas" = Table.RemoveColumns(#"Tipo cambiado", {"Source.Name"})
in
    #"Columnas quitadas"
```

```powerquery
// No olvides cambiar también el origen en 'Archivo de ejemplo' de esa tabla:
let
    Origen = Folder.Files(RutaGold & "\hecho_cotizacion"),
    #"Filas filtradas" = Table.SelectRows(Origen, each ([Extension] = ".parquet")),
    Navegación1 = #"Filas filtradas"{0}[Content]
in
    Navegación1
```

4. Para cambiar la ruta en otro PC (por ejemplo, el ordenador del profesor): **Inicio → Transformar datos (flecha desplegable) → Editar parámetros** → pegas la nueva ruta → **Aceptar** → **Aplicar cambios**.

### 2.4. Ajuste previo imprescindible: desactivar *Fecha/hora automática*

Antes de construir gráficos de series temporales, desactiva las tablas de fechas ocultas que Power BI crea por defecto para cada columna de tipo fecha:

1. **Archivo → Opciones y configuración → Opciones**.
2. En la columna izquierda, sección **Archivo actual → Carga de datos**.
3. En **Inteligencia de tiempo**, **desmarca** `Fecha/hora automática` → **Aceptar**.

**Por qué hacerlo:** evita que Power BI cree jerarquías internas ocultas en `hechos[Date]` y `dim_fecha[Date]`, ahorra memoria, permite ejes temporales continuos limpios y garantiza que toda la lógica de fechas pase por tu tabla `dim_fecha`.

---

## 3. Vista Modelo: construir y depurar el modelo en estrella

Abre la **Vista de modelo** (tercer icono de la barra izquierda). Un **modelo en estrella** (*star schema*) coloca la tabla de hechos en el centro y cada dimensión alrededor conectada directamente a ella por su clave, sin encadenar dimensiones entre sí.

```mermaid
erDiagram
    dim_empresa ||--o{ hechos : "Ticker (1:*)"
    dim_fecha ||--o{ hechos : "Date (1:*)"
    dim_sector ||--o{ hechos : "Sector (1:*)"
```

### 3.1. Relaciones correctas del modelo IBEX

| Relación | Tabla origen (Muchos `*`) | Tabla destino (Uno `1`) | Cardinalidad | Filtro cruzado | Estado |
|---|---|---|---:|---|---|
| Empresa | `hechos[Ticker]` | `dim_empresa[Ticker]` | `*:1` | **Única** (`dim_empresa` → `hechos`) | Activa |
| Fecha | `hechos[Date]` | `dim_fecha[Date]` | `*:1` | **Única** (`dim_fecha` → `hechos`) | Activa |
| Sector | `hechos[Sector]` | `dim_sector[Sector]` | `*:1` | **Única** (`dim_sector` → `hechos`) | Activa |

Para crear o editar una relación:
- **Crear:** arrastra la clave desde la tabla de hechos hasta la clave homónima en la dimensión (o ve a **Inicio → Administrar relaciones → Nuevo…**).
- **Editar:** doble clic sobre la línea de la relación en el diagrama.

### 3.2. Conceptos clave de las relaciones

- **Cardinalidad `*:1` (Varios a uno):** cada empresa, fecha o sector aparece **una sola vez** en su dimensión (`1`) y **muchas veces** en `hechos` (`*`). Power BI muestra `1` en el lado de la dimensión y `*` en el lado de `hechos`.
- **Dirección del filtro cruzado — Única frente a Ambas:**
  - Con dirección **Única** (flecha apuntando de la dimensión hacia `hechos`), al filtrar un sector o un año, el filtro baja a `hechos` y recalcula las medidas.
  - Con dirección **Ambas** (bidireccional), un filtro en `hechos` sube a otras dimensiones. **Por qué evitar `Ambas`:** introduce **ambigüedad** (varios caminos posibles para propagar filtros), degrada el rendimiento y produce filtros laterales inesperados (p. ej., filtrar una fecha ocultaría empresas que no cotizaron ese día). Mantén siempre **Única**.
- **Relación activa frente a inactiva:**
  - **Activa** (línea continua): se aplica automáticamente en todos los visuales y medidas. Solo puede existir **un camino activo** entre dos tablas.
  - **Inactiva** (línea discontinua): se ignora salvo que una medida DAX la active explícitamente con `USERELATIONSHIP(tabla1[col], tabla2[col])` (útil cuando una tabla de hechos tiene dos fechas, p. ej., *FechaPedido* y *FechaEnvío*).

> **Cuidado — El problema real del IBEX (copo de nieve accidental):** como `dim_empresa` también tiene una columna `Sector`, la autodetección de Power BI suele crear la relación `dim_empresa[Sector] → dim_sector[Sector]` (convirtiendo parte del modelo en **copo de nieve**) y deja **inactiva** (discontinua) la relación directa `hechos[Sector] → dim_sector[Sector]`.
> **Solución exacta:**
> 1. Haz clic derecho sobre la línea `dim_empresa → dim_sector` → **Eliminar**.
> 2. Haz doble clic sobre la línea discontinua `hechos → dim_sector` → marca **Activar esta relación** → **Aceptar**.

### 3.3. Marcar como tabla de fechas y ajustes de resumen

1. **Marcar `dim_fecha` como tabla de fechas:** selecciona `dim_fecha` en el panel **Datos** → pestaña **Herramientas de tablas → Marcar como tabla de fechas** → activa el interruptor y selecciona la columna **`Date`** → **Guardar**.
   - **Requisito:** la columna de fecha no puede tener duplicados ni nulos.
   - **Nota sobre Time Intelligence:** las funciones `TOTALYTD`, `SAMEPERIODLASTYEAR` o `DATEADD` exigen fechas **continuas** (todos los días naturales del año, sin huecos de fines de semana). Como `dim_fecha` del IBEX solo tiene 532 días hábiles, si el examen pide inteligencia de tiempo usa una tabla `Calendario` continua (ver sección 5.2, fórmula 26).
2. **Desactivar la suma por defecto en columnas numéricas de dimensiones:** Power BI marca cualquier columna numérica con el icono `Σ` (*Sumar*). En `dim_fecha` (`Anio`, `Trimestre`, `Mes`, `Dia_Semana_Num`) y `dim_empresa` (`MarketCap`, `Beta`, `DividendYield`, `RecomendacionMedia`), selecciona cada columna → **Herramientas de columnas → Resumen → No resumir**. Así al arrastrar `Anio` a una tabla o segmentador nunca lo sumará (`2024 + 2025 = ...`).
3. **Ocultar claves foráneas de `hechos` (buena práctica):** en la Vista de modelo, puedes pulsar el icono del ojo en `hechos[Ticker]`, `hechos[Date]` y `hechos[Sector]` para obligarte a usar siempre las columnas de las dimensiones en ejes y segmentadores (las medidas DAX siguen pudiendo leer columnas ocultas).

### 3.4. Problemas típicos del modelo y cómo resolverlos

| Síntoma | Causa más habitual | Cómo se arregla |
|---|---|---|
| Power BI crea una relación `*:*` (varios a varios) | Hay duplicados o valores `null` en la clave de la dimensión. | Revisa en Power Query que la dimensión tenga `Quitar duplicados` y sin nulos en su PK (o `dropDuplicates` en Spark). |
| No deja crear la relación o aparece aviso de tipos | La clave tiene tipo distinto en cada tabla (p. ej. `Date` como Texto en una y Fecha en otra). | Vuelve a Power Query y pon el mismo tipo en ambas tablas. |
| Al filtrar en un segmentador los gráficos no cambian | El segmentador usa una columna de `hechos` en lugar de la dimensión, o la relación está inactiva, o las interacciones están desactivadas. | Usa siempre campos de `dim_*` en ejes/segmentadores; verifica línea continua y *Editar interacciones*. |
| Aparece un valor `(En blanco)` en un segmentador o gráfico | Existen valores en la FK de `hechos` que no existen en la PK de la dimensión (fallo de integridad referencial). | Revisa en Spark con un `left_anti` qué claves faltan en la dimensión. |
| Al arrastrar `Anio` o `Close` el gráfico suma todos los valores | Agregación implícita `Suma` por defecto. | Cambia *Resumen* a *No resumir* en atributos de dimensión y crea **medidas DAX explícitas** para métricas. |

---

## 4. Visuales, interactividad, filtros y formato

Antes de elegir un gráfico aplica dos principios: **comprender al usuario** (¿decisión estratégica, seguimiento operativo o exploración analítica?) y **validar los datos** (comprobar escalas y totales contra Spark). Cada tipo de visual responde a una pregunta distinta.

### 4.1. Catálogo de visuales: configuración, pregunta y justificación

#### 1. Tarjeta / Tarjeta (nueva) / KPI
- **Qué pregunta responde:** *¿Cuál es el valor resumen actual de una métrica clave de un vistazo?*
- **Campos típicos:** una o varias medidas DAX (`[Empresas]`, `[Sesiones]`, `[Retorno medio %]`, `[Sentimiento medio]`). Con **Tarjeta (nueva)** puedes poner las 4 medidas en una sola fila alineada y con estilo uniforme.
- **Cuándo usar KPI:** cuando además del valor actual quieres compararlo con un **objetivo** (*Objetivo*) y mostrar su tendencia temporal (*Eje de tendencia*).
- **Frase de justificación para el informe:**
  > *"Se emplea un visual de Tarjeta en la parte superior del cuadro de mando para destacar de un vistazo las métricas globales de contexto (número de empresas, sesiones, retorno y sentimiento medios) antes de descender al detalle gráfico."*

#### 2. Gráfico de líneas
- **Qué pregunta responde:** *¿Cómo evoluciona una magnitud numérica a lo largo de un continuo (especialmente el tiempo)?*
- **Campos típicos:** **Eje X:** `dim_fecha[Date]` (tipo *Continuo*); **Eje Y:** `hechos[Close]` (como *Promedio*) o una medida; **Leyenda:** opcional (máximo 3-4 series para no saturar).
- **Extras útiles:** pestaña **Análisis** (icono lupa en Visualizaciones) → activar **Línea de tendencia** (recta de regresión lineal), **Línea de promedio** o **Línea constante en eje Y** (p. ej., `0` en retornos o `50` en sentimiento).
- **Frase de justificación para el informe:**
  > *"Se selecciona un gráfico de líneas porque el eje horizontal es una variable temporal continua; permite identificar con claridad la tendencia, el ritmo de cambio, la volatilidad y los puntos de inflexión de la serie."*

> **Cuidado:** si graficas `Close` en euros sin filtrar una sola empresa, el promedio mezcla acciones de 3 € (Telefónica) con otras de 60 € (Indra). Acompaña siempre el gráfico de precio con un segmentador de `dim_empresa[Ticker]` en **selección única**, o bien grafica el **retorno porcentual** (escala comparable).

#### 3. Gráfico de barras agrupadas (horizontales) / columnas agrupadas (verticales)
- **Qué pregunta responde:** *¿Cómo se comparan magnitudes entre categorías discretas? ¿Cuál es mayor, menor o cuál es el ranking?*
- **Regla de orientación:**
  - **Columnas verticales:** cuando el eje X tiene un orden natural corto (días de la semana, meses, trimestres).
  - **Barras horizontales:** cuando las etiquetas de categoría son largas (nombres de sectores o empresas) o se muestra un ranking Top N.
- **Campos típicos:** **Eje X/Y:** `dim_fecha[Dia_Semana]` o `dim_sector[Sector]`; **Valores:** `[Retorno medio %]`.
- **Frase de justificación para el informe:**
  > *"Se elige un gráfico de barras/columnas para comparar una métrica agregada entre categorías discretas, ya que la longitud desde una línea base común en cero facilita la comparación precisa y el ordenamiento entre grupos."*

#### 4. Histograma (con *Nuevo grupo → Discretizar*)
- **Qué pregunta responde:** *¿Cómo se distribuye una variable numérica continua? ¿Es simétrica, está sesgada o presenta colas extremas?*
- **Cómo se construye en Power BI** (no existe un visual nativo llamado "Histograma"):
  1. En el panel **Datos**, clic derecho sobre la variable continua (p. ej. `hechos[Retorno_Diario_Pct]`) → **Nuevo grupo**.
  2. En el diálogo *Grupos*:
     - **Nombre:** `Retorno_Diario_Pct (discretizaciones)` (o `Bins Retorno`).
     - **Tipo de grupo:** **`Discretizar`**.
     - **Tipo de discretización:** elige una de las dos opciones:
       - **`Tamaño del bin`**: fija el ancho del intervalo (p. ej., `0,5` o `1` punto porcentual — ideal para interpretar retornos).
       - **`Número de discretizaciones`**: fija cuántas barras quieres en total (p. ej., `20`).
     - Pulsa **Aceptar**. Aparece un campo nuevo con icono de cuadrados agrupados.
  3. Inserta un **Gráfico de columnas agrupadas**:
     - **Eje X:** el nuevo campo discretizado (`Retorno_Diario_Pct (discretizaciones)`).
     - **Eje Y:** `hechos[Retorno_Diario_Pct]` cambiado a **Recuento** (o la medida `[Total Registros]`).
  4. En **Formato → Eje X → Tipo**, usa *Continuo* (si el campo es numérico) o *Categórico* ordenando ascendentemente por el bin, y reduce el espaciado en **Columnas → Espaciado** para que las barras queden juntas como un histograma clásico.
- **Frase de justificación para el informe:**
  > *"Se construye un histograma discretizando la variable continua en intervalos regulares (bins) sobre un gráfico de columnas para analizar la forma de la distribución: concentración central, asimetría y presencia de valores extremos (colas)."*

#### 5. Gráfico de dispersión (*scatter*) y 6. Gráfico de burbujas
- **Qué pregunta responde:** *¿Existe relación o correlación entre dos variables numéricas? ¿Hay agrupaciones (clusters) o valores atípicos (outliers)?*
- **Campos típicos:**
  - **Valores** (nivel de detalle de cada punto): `dim_sector[Sector]` o `dim_empresa[Ticker]`.
  - **Eje X:** `[Sentimiento medio]` (o `[VolatilidadMedia]`).
  - **Eje Y:** `[Retorno medio %]`.
  - **Tamaño** *(convierte dispersión en burbujas)*: `[VolatilidadMedia]` o `SUM(dim_empresa[MarketCap])`.
  - **Leyenda** *(color)*: `dim_sector[Sector]` o `prediction` (en clustering).
- **¿Cuántas variables caben en un gráfico de burbujas?** Hasta **4 variables** a la vez: posición **X**, posición **Y**, **Tamaño** (3ª variable numérica) y **Color/Leyenda** (4ª variable categórica) — e incluso una 5ª dinámica en **Eje de reproducción** (*Play Axis*, p. ej., `Anio` o `Mes`). En la práctica conviene no pasar de 3-4 para no saturar la lectura.
- **Extras útiles:** en **Formato**, activa **Etiquetas de categoría** para leer el nombre de cada sector/empresa junto al punto; en **Análisis**, añade **Línea de promedio** en X y en Y para dividir el plano en cuatro cuadrantes.
- **Frase de justificación para el informe:**
  > *"Se utiliza un diagrama de dispersión con burbujas para estudiar la posible correlación entre dos magnitudes numéricas (X e Y) e incorporar una tercera dimensión mediante el tamaño de cada punto, permitiendo detectar patrones, cuadrantes y valores atípicos."*

#### 7. Gráfico circular / de anillos (tarta) — y cuándo NO usarlo
- **Qué pregunta responde:** *¿Qué proporción o porcentaje del 100 % representa cada parte respecto al total?*
- **Cuándo SÍ:** 2 a 4 categorías como máximo, con diferencias claras entre porciones (p. ej., `% de días alcistas frente a bajistas` o reparto en 3 clústeres).
- **Cuándo NO usarlo:** **nunca** con muchas categorías (11 sectores o 36 empresas), con valores negativos (los retornos pueden ser negativos) ni cuando las diferencias son pequeñas, porque el ojo humano compara muy mal ángulos y áreas; en todos esos casos usa **barras horizontales**.
- **Frase de justificación (si lo usas bien):**
  > *"Se utiliza un gráfico circular únicamente para mostrar la composición porcentual sobre el total al tratarse de pocas categorías mutuamente excluyentes con pesos bien diferenciados."*

#### 8. Tabla y Matriz (+ 9. Mapa de calor con formato condicional)
- **Qué pregunta responde:**
  - **Tabla:** consulta exacta de atributos y métricas por fila (p. ej., ficha de empresas: Industria, MarketCap, Beta, Retorno, Volatilidad).
  - **Matriz:** tabla dinámica de doble entrada (p. ej., **Filas:** `dim_sector[Sector]`, **Columnas:** `dim_fecha[Mes]` o `dim_fecha[Dia_Semana]`, **Valores:** `[Retorno medio %]`).
- **Cómo convertir una Matriz en Mapa de calor (*heatmap*):**
  1. Selecciona la matriz → panel **Formato (pincel) → Elementos de celda**.
  2. Selecciona la serie/medida en *Aplicar configuración a* → activa **Color de fondo** → pulsa el botón **`fx`**.
  3. **Estilo de formato:** *Degradado*.
  4. **En qué campo debemos basar esto:** `[Retorno medio %]`.
  5. Marca **Agregar un color medio** (*Personalizado = `0`*, color blanco/neutro), **Mínimo** en rojo suave y **Máximo** en azul/verde → **Aceptar**.
  6. Opcional: aplica la misma regla al **Color de fuente** si quieres ocultar los números o dejarlos contrastados.
- **Frase de justificación para el informe:**
  > *"Se emplea una matriz con formato condicional en degradado (mapa de calor) para cruzar dos dimensiones categóricas y localizar inmediatamente los focos positivos y negativos sin perder el valor numérico exacto en cada celda."*

#### 10. Gráfico de líneas y columnas agrupadas (combinado)
- **Qué pregunta responde:** *¿Cómo evolucionan a la vez dos magnitudes con escalas distintas sobre el mismo eje (p. ej., Retorno % y Sentimiento 0-100)?*
- **Campos típicos:** **Eje X:** `dim_fecha[Date]` o `dim_fecha[Mes]`; **Eje Y de columna:** `[Retorno medio %]`; **Eje Y de línea:** `[Sentimiento medio]`. Activa en **Formato → Eje Y secundario → Activado** para que cada métrica tenga su propia escala.
- **Frase de justificación para el informe:**
  > *"Se utiliza un gráfico combinado de columnas y línea con doble eje Y para contrastar en paralelo dos variables de distinta escala sobre el mismo eje temporal."*

### 4.2. Segmentadores, interacciones, filtros y ordenación

#### Segmentación de datos (*slicer*)
1. Haz clic en una zona vacía del lienzo → en **Visualizaciones**, elige **Segmentación de datos**.
2. Arrastra el campo de la **dimensión** (p. ej. `dim_empresa[Ticker]` o `dim_sector[Sector]`).
3. **Estilos útiles** (**Formato → Configuración de la segmentación → Opciones → Estilo**):
   - *Lista vertical*: lista visible con casillas.
   - *Menú desplegable*: ocupa mínimo espacio en dashboards densos.
   - *Mosaico*: botones horizontales clicables (ideal para los 11 sectores).
   - *Entre* (en campos Fecha o numéricos): deslizador de rango.
4. **Selección única:** **Formato → Configuración de la segmentación → Selección → Selección única = Activado** (obligatorio para el selector de `Ticker` cuando graficas `Close`).
5. **Limpiar filtro:** icono de goma de borrar en la esquina superior derecha del segmentador (o volver a clicar el elemento).

> **Importante:** un segmentador solo filtra los visuales de su **misma página**, salvo que lo sincronices desde **Vista → Sincronizar segmentaciones**.

#### Editar interacciones entre visuales
Por defecto, cualquier clic o segmentador filtra o resalta todos los demás gráficos de la página. Para impedirlo (p. ej., que el segmentador de `Ticker` no cambie las tarjetas globales del IBEX ni el gráfico por sectores):

1. Selecciona el **visual origen** (el segmentador de `Ticker`).
2. Pestaña superior **Formato → Editar interacciones**.
3. En la esquina superior derecha de cada visual destino aparecen iconos pequeños:
   - **Embudo** (*Filtrar*): filtra los datos del visual destino.
   - **Gráfico con porción** (*Resaltar*): mantiene el total atenuado y destaca la parte seleccionada.
   - **Círculo tachado (`⊘`)** (*Ninguno*): **ignora** el filtro de ese segmentador.
4. Haz clic en **`⊘` (Ninguno)** sobre las tarjetas globales y los visuales de mercado completo.
5. Vuelve a pulsar **Formato → Editar interacciones** para salir del modo edición.

#### Niveles de filtro y filtro Top N
En el panel lateral **Filtros** hay tres ámbitos:
- **Filtros de este objeto visual:** afectan solo al gráfico seleccionado.
- **Filtros de esta página:** afectan a toda la pestaña actual.
- **Filtros de todas las páginas:** afectan a todo el informe.

**Cómo aplicar un filtro Top N (p. ej., Top 5 empresas por retorno):**
1. Selecciona el gráfico de barras (`dim_empresa[Ticker]` y `[Retorno medio %]`).
2. En el panel **Filtros → Filtros de este objeto visual**, despliega `Ticker`.
3. **Tipo de filtro:** cambia *Filtrado básico* por **`Top N`**.
4. **Mostrar elementos:** `Superior` → `5`.
5. **Por valor:** arrastra la medida `[Retorno medio %]` → pulsa **Aplicar filtro**.

#### Ordenar ejes correctamente (*Ordenar por columna*)
Power BI ordena los textos alfabéticamente (`Friday`, `Monday`, `Thursday`, `Tuesday`, `Wednesday` o `Abril`, `Agosto`, `Diciembre`…). Para ordenar por orden cronológico:

1. En la **Vista de tabla** o **Vista de informe**, selecciona en el panel **Datos** la columna de texto que quieres ordenar: **`dim_fecha[Dia_Semana]`**.
2. Pestaña superior **Herramientas de columnas → Ordenar por columna → `Dia_Semana_Num`**.
3. En el gráfico de barras, pulsa **`...` (Más opciones)** en la esquina del visual → **Ordenar eje → `Dia_Semana`** y **Orden ascendente**.

> **Cuidado:** para que *Ordenar por columna* funcione, debe existir correspondencia **1 a 1** entre cada texto único y su número (p. ej., todos los `"Monday"` tienen siempre `1`; nunca dos números distintos para un mismo texto).

#### Temas visuales (`Vista → Temas`)
Para dar coherencia profesional al dashboard sin retocar cada gráfico a mano:
- **Vista → Temas** → elige una paleta integrada o pulsa **Personalizar el tema actual** para fijar colores de datos (1 color principal + 1 secundario para contraste, p. ej. `#3257A8` y `#37A794`), tipografía, color de fondo de página y bordes de visuales.
- También puedes importar un fichero JSON con **Examinar temas** (en el proyecto existe `powerbi/Tema.json`).

---

## 5. DAX a fondo y recetario para el IBEX-35

> **Cuidado con los separadores en DAX:** en el estándar de Power BI (y en los ficheros `.tmdl` del proyecto), los argumentos de las funciones se separan con **coma `,`** y los decimales con **punto `.`**. Si el Power BI Desktop del aula tiene configurados separadores regionales españoles antiguos, sustituye `,` por `;` y `.` por `,`. La barra de fórmulas de Power BI te muestra el separador esperado en el tooltip al escribir el paréntesis.

### 5.1. Medidas frente a columnas calculadas (contexto de fila vs contexto de filtro)

| Característica | Columna calculada | Medida |
|---|---|---|
| **Cuándo se evalúa** | Al actualizar/cargar el modelo (estática). | Al vuelo, cada vez que el usuario cambia un filtro o interactúa con un gráfico (dinámica). |
| **Dónde vive** | Ocupa memoria RAM como una columna más de la tabla. | Solo guarda la fórmula; ocupa 0 bytes en la tabla. |
| **Contexto de evaluación** | **Contexto de fila** (conoce los valores de *esa* fila concreta). | **Contexto de filtro** (conoce qué sectores, fechas o tickers están filtrados en la celda del visual). |
| **Para qué se usa** | Crear etiquetas/categorías para poner en ejes, leyendas o segmentadores (ej. `DiaSemana_ES`, `TipoDia`). | Cualquier cálculo agregado: promedios, ratios, totales, rankings, YTD, variaciones %, correlaciones. |
| **Cuándo evitarla** | Nunca uses una columna calculada para un porcentaje/ratio que luego vas a agregar (la media de ratios ≠ ratio de sumas). Además, si es una transformación pesada (ej. `lag()`), hazla en **Spark**, no en DAX. | No puedes colocar una medida en un Eje X categórico ni en un segmentador. |

#### Reglas de oro de DAX para el examen
1. **Referencias:** cualifica siempre las columnas con su tabla (`hechos[Close]`), y **nunca** cualifiques las medidas (`[Retorno medio %]`). Así distingues al instante qué es columna y qué es medida.
2. **Transición de contexto:** al usar `CALCULATE(...)` dentro de un contexto de fila (p. ej. dentro de `SUMX`, `RANKX` o una columna calculada), `CALCULATE` transforma la fila actual en un filtro equivalente. Por eso en `RANKX` debes pasar una medida (que lleva `CALCULATE` implícito) o envolver la agregación en `CALCULATE`.
3. **Usa `DIVIDE(num, den, 0)`** en vez de `num / den`: evita errores `Infinity` o `NaN` cuando el denominador es `0` o `BLANK()`.
4. **Usa `VAR ... RETURN`**: evita recalcular la misma expresión dos veces, facilita la depuración y hace las fórmulas mucho más legibles.

---

### 5.2. Recetario DAX (35 fórmulas comentadas para la gold del IBEX)

#### Bloque A — Agregaciones básicas y recuentos (1–7)

##### 1. Número de empresas distintas (`DISTINCTCOUNT`)
- **Para qué sirve:** contar cuántas empresas aparecen en el contexto actual (tarjeta global o dentro de un sector).
```dax
Empresas = DISTINCTCOUNT(hechos[Ticker])
```
> **Cuidado:** `COUNT(hechos[Ticker])` contaría 19 152 filas, no 36 empresas. Si quieres contar empresas aunque no tengan cotizaciones en un rango de fechas, usa `DISTINCTCOUNT(dim_empresa[Ticker])`.

##### 2. Número de sesiones bursátiles (`DISTINCTCOUNT`)
- **Para qué sirve:** contar cuántos días de cotización distintos hay en el filtro activo.
```dax
Sesiones = DISTINCTCOUNT(hechos[Date])
```
> **Cuidado:** usar `hechos[Date]` asegura que solo cuenta días en los que realmente hubo cotización para la empresa o sector filtrado.

##### 3. Total de registros / observaciones (`COUNTROWS`)
- **Para qué sirve:** contar filas de la tabla de hechos (útil como eje Y de un histograma o para verificar la carga).
```dax
Total Registros = COUNTROWS(hechos)
```
> **Cuidado:** `COUNTROWS(hechos)` cuenta también las filas que tengan nulos en `Sentimiento` o `Retorno_Diario_Pct`. Si quieres contar solo filas con retorno informado, usa `COUNT(hechos[Retorno_Diario_Pct])`.

##### 4. Retorno medio diario % (`AVERAGE`)
- **Para qué sirve:** métrica central de rentabilidad diaria del IBEX, sector o empresa.
```dax
Retorno medio % = AVERAGE(hechos[Retorno_Diario_Pct])
```
> **Cuidado:** `Retorno_Diario_Pct` ya viene multiplicado por 100 desde Spark (`0.10` = `0,10 %`). Formatea esta medida como decimal `0.00` (no como `%`), o divide entre 100 si quieres formato `%`.

##### 5. Sentimiento medio (`AVERAGE`)
- **Para qué sirve:** nivel medio de sentimiento del mercado/sector (escala 0-100, neutro = 50).
```dax
Sentimiento medio = AVERAGE(hechos[Sentimiento])
```
> **Cuidado:** en `hechos` el sentimiento viene a nivel Sector-Día repetido por cada empresa del sector. Un sector con 7 empresas (Financial Services) pesa 7 veces más en la media global que uno con 1 empresa (Energy).

##### 6. Volumen total negociado (`SUM`)
- **Para qué sirve:** suma de títulos negociados en el periodo/empresa/sector.
```dax
Volumen Total = SUM(hechos[Volume])
```
> **Cuidado:** en la tabla `hechos`, `Volume` es número entero de 64 bits (`int64`). Formatea la medida con separador de miles (`#,0`) para que se lea fácilmente en tarjetas y ejes.

##### 7. Precio medio ponderado por volumen — VWAP (`DIVIDE` + `SUMX`)
- **Para qué sirve:** calcular el precio medio ponderado por el volumen negociado de cada sesión (más fiel que una media simple de `Close`).
```dax
Precio VWAP =
DIVIDE(
    SUMX(hechos, hechos[Close] * hechos[Volume]),
    SUM(hechos[Volume])
)
```
> **Cuidado:** solo tiene sentido interpretable para **una única empresa** (o con el segmentador de `Ticker` en selección única); entre empresas distintas mezcla acciones de precios muy diferentes.

---

#### Bloque B — Modificar el contexto de filtro: `CALCULATE`, `ALL`, `ALLEXCEPT`, `REMOVEFILTERS`, `FILTER` (8–14)

##### 8. Retorno medio global del IBEX (`CALCULATE` + `REMOVEFILTERS`)
- **Para qué sirve:** mantener siempre la referencia del IBEX completo (0,10 %) aunque el visual esté desglosado por empresa o sector.
```dax
Retorno Medio IBEX =
CALCULATE(
    [Retorno medio %],
    REMOVEFILTERS(dim_empresa),
    REMOVEFILTERS(dim_sector)
)
```
> **Cuidado:** si pones `REMOVEFILTERS(hechos)` eliminarás también el filtro de fechas (`dim_fecha`). Quitar solo los filtros de `dim_empresa` y `dim_sector` permite que siga respondiendo a un segmentador de año o mes.

##### 9. Retorno medio del sector al que pertenece la empresa (`ALLEXCEPT`)
- **Para qué sirve:** en una tabla por empresa, comparar cada compañía contra la media de su propio sector.
```dax
Retorno Medio Sector =
CALCULATE(
    [Retorno medio %],
    ALLEXCEPT(hechos, dim_sector[Sector], dim_fecha[Date])
)
```
> **Cuidado:** `ALLEXCEPT` elimina **todos** los filtros de `hechos` salvo las columnas enumeradas. En modelos en estrella suele ser más predecible y seguro escribir `CALCULATE([Retorno medio %], REMOVEFILTERS(dim_empresa))` que `ALLEXCEPT` sobre la tabla de hechos.

##### 10. Exceso de retorno frente al IBEX (Alpha simple)
- **Para qué sirve:** medir cuántos puntos porcentuales rinde una empresa o sector por encima (o debajo) de la media del índice.
```dax
Exceso Retorno vs IBEX = [Retorno medio %] - [Retorno Medio IBEX]
```
> **Cuidado:** reutiliza siempre medidas ya creadas en lugar de reescribir `AVERAGE(...)` dentro de cada fórmula; si cambias la definición base, se actualiza todo automáticamente.

##### 11. Porcentaje de volumen sobre el total del IBEX (`DIVIDE` + `ALL`)
- **Para qué sirve:** calcular qué peso representa una empresa o sector respecto al volumen total negociado.
```dax
% Volumen sobre Total =
DIVIDE(
    [Volumen Total],
    CALCULATE([Volumen Total], ALL(dim_empresa), ALL(dim_sector))
)
```
> **Cuidado:** aquí el resultado sí está entre `0` y `1`, así que aplícale formato **Porcentaje (`0.00 %`)**. Si quieres que el denominador respete filtros externos de la página (como un segmentador de sectores), usa `ALLSELECTED` en lugar de `ALL`.

##### 12. Número de sesiones alcistas (`CALCULATE` con filtro)
- **Para qué sirve:** contar cuántas observaciones cerraron con retorno positivo (`> 0`).
```dax
Sesiones Alcistas =
CALCULATE(
    COUNTROWS(hechos),
    hechos[Retorno_Diario_Pct] > 0
)
```
> **Cuidado:** evita escribir `FILTER(hechos, hechos[Retorno_Diario_Pct] > 0)` para condiciones simples sobre una única columna; el predicado directo `hechos[Retorno_Diario_Pct] > 0` es mucho más rápido en el motor VertiPaq.

##### 13. Porcentaje de días alcistas — Win Rate (`DIVIDE` + `CALCULATE`)
- **Para qué sirve:** medir la consistencia alcista (qué proporción de sesiones con retorno válido terminan en positivo).
```dax
% Dias Alcistas =
VAR ConRetorno = COUNT(hechos[Retorno_Diario_Pct])
RETURN
DIVIDE([Sesiones Alcistas], ConRetorno)
```
> **Cuidado:** usa `COUNT(hechos[Retorno_Diario_Pct])` como denominador (excluye los 36 nulos del primer día) y no `COUNTROWS(hechos)`, para no infravalorar ligeramente el porcentaje. Aplica formato `%`.

##### 14. Retorno medio en días de sentimiento optimista (`CALCULATE` + `FILTER`)
- **Para qué sirve:** contrastar si el retorno medio es mayor cuando el sentimiento supera el umbral neutro (`> 50`).
```dax
Retorno Sentimiento Alto =
CALCULATE(
    [Retorno medio %],
    hechos[Sentimiento] > 50
)
```
> **Cuidado:** si necesitas combinar **dos columnas** en una misma condición (p. ej., `hechos[Close] > hechos[Open]` y `hechos[Sentimiento] > 50`), entonces sí debes envolverlo en `FILTER(hechos, hechos[Close] > hechos[Open] && hechos[Sentimiento] > 50)` porque un predicado simple de `CALCULATE` no permite comparar dos columnas entre sí.

---

#### Bloque C — Iteradores y rankings: `SUMX`, `AVERAGEX`, `RANKX` (15–18)

##### 15. Importe negociado aproximado en euros (`SUMX`)
- **Para qué sirve:** multiplicar precio por volumen fila a fila y sumar el total (`SUM(Close) * SUM(Volume)` sería completamente erróneo).
```dax
Importe Negociado EUR =
SUMX(
    hechos,
    hechos[Close] * hechos[Volume]
)
```
> **Cuidado:** los iteradores (`SUMX`, `AVERAGEX`) recorren la tabla fila a fila. Pasa siempre la tabla más pequeña posible o una tabla ya filtrada si la tabla de hechos tiene millones de filas.

##### 16. Rango intradía medio en euros (`AVERAGEX`)
- **Para qué sirve:** amplitud media absoluta entre máximo y mínimo de la sesión (`High - Low`).
```dax
Rango Intradia Medio EUR =
AVERAGEX(
    hechos,
    hechos[High] - hechos[Low]
)
```
> **Cuidado:** en euros absolutos una empresa de 60 € tendrá mayor rango que una de 3 € aunque porcentualmente sea menos volátil. Para comparar empresas usa `VolatilidadMedia` (`Rango_Dia_Pct`).

##### 17. Ranking de empresas por retorno medio (`RANKX`)
- **Para qué sirve:** asignar la posición 1, 2, 3… a cada empresa según su retorno medio dentro de la selección activa.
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
> **Cuidado:** tres fallos clásicos en `RANKX`: (1) olvidar `ALLSELECTED` o `ALL` en el primer argumento (sin eso, todas las filas devuelven `1`); (2) poner `AVERAGE(hechos[Retorno_Diario_Pct])` directo sin envolverlo en medida ni `CALCULATE` (todas dan `1` por falta de transición de contexto); (3) no controlar el total con `HASONEVALUE` (la fila Total mostraría un número absurdo).

##### 18. Medida filtrada Top 5 (`IF` + `RANKX`)
- **Para qué sirve:** mostrar el retorno solo para las 5 mejores empresas cuando quieres controlar el Top N desde DAX en lugar del panel de filtros.
```dax
Retorno Top 5 =
IF([Ranking Retorno Empresa] <= 5, [Retorno medio %], BLANK())
```
> **Cuidado:** en Power BI las filas que devuelven `BLANK()` se ocultan automáticamente en gráficos y tablas, por lo que esta medida actúa como filtro dinámico.

---

#### Bloque D — Estadística, riesgo, extremos y correlación (19–25)

##### 19. Volatilidad media intradía % (`AVERAGE`)
- **Para qué sirve:** medida oficial del proyecto del alumno (`VolatilidadMedia`), basada en el rango diario porcentual `(High - Low) / Open * 100`.
```dax
VolatilidadMedia = AVERAGE(hechos[Rango_Dia_Pct])
```
> **Cuidado:** igual que `Retorno medio %`, ya está en puntos porcentuales (`2.18` = `2,18 %`); usa formato `0.00`.

##### 20. Volatilidad clásica de retornos — desviación estándar (`STDEV.P`)
- **Para qué sirve:** medir la dispersión estadística de los retornos diarios (riesgo financiero clásico).
```dax
Volatilidad Retornos % = STDEV.P(hechos[Retorno_Diario_Pct])
```
> **Cuidado:** `STDEV.P` calcula la desviación estándar poblacional (divide por $N$) y `STDEV.S` la muestral (divide por $N-1$). Con >100 sesiones la diferencia es mínima, pero conviene indicar en el informe cuál usas. Si quieres anualizarla en finanzas, multiplica por `SQRT(252)`.

##### 21. Ratio Retorno / Riesgo (Sharpe simplificado)
- **Para qué sirve:** evaluar qué empresa o sector ofrece más rentabilidad por unidad de volatilidad asumida.
```dax
Ratio Retorno Riesgo =
DIVIDE([Retorno medio %], [Volatilidad Retornos %])
```
> **Cuidado:** una empresa con retorno muy alto pero volatilidad extrema (como Solaria o Indra) puede tener un ratio similar a otra más estable con menor retorno.

##### 22. Precio de cierre máximo y mínimo (`MAX` / `MIN`)
- **Para qué sirve:** detectar el rango histórico de cotización de una empresa en el periodo filtrado.
```dax
Cierre Maximo = MAX(hechos[Close])
Cierre Minimo = MIN(hechos[Close])
```
> **Cuidado:** al igual que `Close`, solo son comparables cuando está filtrada una única empresa.

##### 23. Retorno acumulado compuesto % (`PRODUCTX`)
- **Para qué sirve:** calcular la rentabilidad acumulada real del periodo componiendo los retornos diarios: $\prod (1 + r_t) - 1$. (Sumar retornos diarios es matemáticamente incorrecto para periodos largos).
```dax
Retorno Acumulado % =
PRODUCTX(
    FILTER(hechos, NOT ISBLANK(hechos[Retorno_Diario_Pct])),
    1 + hechos[Retorno_Diario_Pct] / 100
) - 1
```
> **Cuidado:** esta fórmula devuelve un decimal real (`2.876` = `+287,6 %` para Indra), así que aplícale formato **Porcentaje (`0.00 %`)**. Solo úsala con **una empresa filtrada**; si hay varias empresas sin filtrar multiplicaría los retornos de todas entre sí. Para una cartera equiponderada por día, calcula primero el retorno medio de cada fecha con `SUMMARIZE` o `VALUES(dim_fecha[Date])`.

##### 24. Correlación de Pearson: Sentimiento frente a Retorno (`VAR` + `SUMX`)
- **Para qué sirve:** cuantificar numéricamente (entre `-1` y `+1`) la relación lineal que se observa en el gráfico de dispersión Sentimiento vs Retorno.
```dax
Correlacion Sentimiento Retorno =
VAR TablaValida =
    FILTER(
        hechos,
        NOT ISBLANK(hechos[Sentimiento]) && NOT ISBLANK(hechos[Retorno_Diario_Pct])
    )
VAR MediaX = AVERAGEX(TablaValida, hechos[Sentimiento])
VAR MediaY = AVERAGEX(TablaValida, hechos[Retorno_Diario_Pct])
VAR Numerador =
    SUMX(
        TablaValida,
        (hechos[Sentimiento] - MediaX) * (hechos[Retorno_Diario_Pct] - MediaY)
    )
VAR DenX = SUMX(TablaValida, (hechos[Sentimiento] - MediaX) ^ 2)
VAR DenY = SUMX(TablaValida, (hechos[Retorno_Diario_Pct] - MediaY) ^ 2)
RETURN
DIVIDE(Numerador, SQRT(DenX * DenY))
```
> **Cuidado:** es obligatorio filtrar con `NOT ISBLANK(...)` en ambas variables antes de calcular `MediaX` y `MediaY`; si no, `MediaX` se calcularía sobre un subconjunto distinto que `MediaY` y el coeficiente podría salirse de `[-1, 1]`. Si quieres la correlación **a nivel de sector** (los 11 puntos del gráfico de burbujas), itera sobre `VALUES(dim_sector[Sector])` usando `[Sentimiento medio]` y `[Retorno medio %]`.

##### 25. Caída desde el máximo del periodo — Drawdown % (`MAX` + `CALCULATE`)
- **Para qué sirve:** saber cuánto está cayendo una acción respecto al máximo cierre alcanzado hasta esa fecha.
```dax
Drawdown % =
VAR FechaActual = MAX(dim_fecha[Date])
VAR CierreActual = AVERAGE(hechos[Close])
VAR MaxHastaHoy =
    CALCULATE(
        MAX(hechos[Close]),
        FILTER(
            ALLSELECTED(dim_fecha[Date]),
            dim_fecha[Date] <= FechaActual
        )
    )
RETURN
DIVIDE(CierreActual - MaxHastaHoy, MaxHastaHoy)
```
> **Cuidado:** formato **Porcentaje (`0.00 %`)**. Úsala siempre con un único `Ticker` seleccionado.

---

#### Bloque E — Inteligencia de tiempo (*Time Intelligence*) (26–30)

> **Cuidado fundamental con `dim_fecha` y Time Intelligence:** las funciones `TOTALYTD`, `DATESYTD`, `SAMEPERIODLASTYEAR` y `DATEADD` exigen una **tabla de fechas continua** (todos los días naturales del 1 de enero al 31 de diciembre, sin saltarse fines de semana ni festivos) y **marcada como tabla de fechas**. Como `dim_fecha` del IBEX solo tiene días hábiles de bolsa, si el examen pide funciones de Time Intelligence crea una tabla calendario continua en DAX (fórmula 26) o genera las fechas continuas en Spark con `F.sequence(...)`, y relaciónala `1:*` con `hechos[Date]`.

##### 26. Tabla calculada de calendario continuo (`CALENDAR` / `CALENDARAUTO`)
- **Para qué sirve:** crear en 5 segundos una tabla de fechas continua en Power BI (**Modelado → Nueva tabla**) cuando la gold solo trajo días hábiles.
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
> **Cuidado:** `CALENDARAUTO()` escanea todas las columnas de fecha del modelo; es preferible `CALENDAR(fecha_ini, fecha_fin)` acotado a `hechos[Date]` para no generar años fantasma si alguna otra tabla tiene fechas de nacimiento o similares. Después: relaciónala `1:*` con `hechos[Date]` (quitando la relación antigua de `dim_fecha`), márcala como **Tabla de fechas** y ordena `NombreMes` por `Mes` y `DiaSemana` por `DiaSemanaNum`.

##### 27. Volumen acumulado en lo que va de año — YTD (`TOTALYTD` / `DATESYTD`)
- **Para qué sirve:** acumular una métrica aditiva desde el 1 de enero del año en curso hasta la fecha del contexto.
```dax
Volumen YTD = TOTALYTD([Volumen Total], Calendario[Date])
```
Equivalente explícito con `CALCULATE` + `DATESYTD` (más flexible si necesitas añadir filtros extra):
```dax
Volumen YTD (alt) =
CALCULATE(
    [Volumen Total],
    DATESYTD(Calendario[Date])
)
```
> **Cuidado:** `TOTALYTD` sobre un **promedio** como `[Retorno medio %]` calcula el promedio desde enero hasta la fecha, no el retorno acumulado compuesto. Para retorno compuesto YTD usa `CALCULATE([Retorno Acumulado %], DATESYTD(Calendario[Date]))`.

##### 28. Volumen del mismo periodo del año anterior (`SAMEPERIODLASTYEAR`)
- **Para qué sirve:** comparar un mes, trimestre o fecha concreta contra el mismo periodo exacto del año pasado.
```dax
Volumen Ano Anterior =
CALCULATE(
    [Volumen Total],
    SAMEPERIODLASTYEAR(Calendario[Date])
)
```
> **Cuidado:** en el dataset IBEX (octubre 2024 – octubre 2026), los meses de octubre-diciembre de 2024 devolverán `BLANK()` porque no hay datos de 2023; es completamente normal.

##### 29. Volumen del mes anterior (`DATEADD`)
- **Para qué sirve:** desplazar el contexto de fechas un intervalo arbitrario (`DAY`, `MONTH`, `QUARTER`, `YEAR`), positivo o negativo.
```dax
Volumen Mes Anterior =
CALCULATE(
    [Volumen Total],
    DATEADD(Calendario[Date], -1, MONTH)
)
```
> **Cuidado:** a diferencia de `PREVIOUSMONTH` (que siempre devuelve el mes entero anterior aunque el mes actual esté a medias), `DATEADD(..., -1, MONTH)` desplaza exactamente el rango seleccionado, lo que permite comparaciones justas día a día o mes parcial contra mes parcial.

##### 30. Variación porcentual mensual (`DATEADD` + `DIVIDE`)
- **Para qué sirve:** calcular el crecimiento o caída mensual (MoM %) del volumen o del precio medio de cierre.
```dax
Var % Mensual Volumen =
VAR Actual = [Volumen Total]
VAR Anterior =
    CALCULATE(
        [Volumen Total],
        DATEADD(Calendario[Date], -1, MONTH)
    )
RETURN
IF(
    NOT ISBLANK(Anterior),
    DIVIDE(Actual - Anterior, Anterior)
)
```
> **Cuidado:** pon formato **Porcentaje (`+0.0 %;-0.0 %;0.0 %`)**. Comprobar `NOT ISBLANK(Anterior)` evita mostrar un engañoso `+100 %` en el primer mes de la serie.

---

#### Bloque F — Lógica condicional, formato y columnas calculadas (31–35)

##### 31. Clasificación condicional con `SWITCH(TRUE(), ...)` e `IF`
- **Para qué sirve:** etiquetar sesiones o resultados en categorías legibles (alcista, bajista, plana o tramos de rendimiento).
```dax
// Como COLUMNA CALCULADA en 'hechos' (para usar en ejes, leyendas o gráficos circulares)
Tipo_Sesion =
SWITCH(
    TRUE(),
    ISBLANK(hechos[Retorno_Diario_Pct]), "Sin dato",
    hechos[Retorno_Diario_Pct] > 1, "Fuerte subida (>1%)",
    hechos[Retorno_Diario_Pct] > 0, "Subida moderada",
    hechos[Retorno_Diario_Pct] < -1, "Fuerte caida (<-1%)",
    hechos[Retorno_Diario_Pct] < 0, "Caida moderada",
    "Plana"
)
```
Versión compacta binaria con `IF`:
```dax
Signo_Dia = IF(hechos[Retorno_Diario_Pct] >= 0, "Alcista", "Bajista")
```
> **Cuidado:** `SWITCH(TRUE(), ...)` evalúa las condiciones **de arriba abajo** y se detiene en la primera verdadera, así que pon siempre los umbrales más restrictivos (`> 1`) antes que los amplios (`> 0`). Pon `ISBLANK(...)` primero porque en DAX `BLANK() < 0` es falso, pero `BLANK() = 0` se evalúa como verdadero.

##### 32. Etiqueta KPI formateada con signo (`FORMAT`)
- **Para qué sirve:** construir un texto dinámico para subtítulos de tarjetas o descripciones automáticas.
```dax
Resumen Retorno Texto =
"Retorno medio: " & FORMAT([Retorno medio %], "+0.00;-0.00;0.00") & " %"
```
> **Cuidado:** `FORMAT` convierte el número en **Texto**. Nunca pongas una medida con `FORMAT` en el Eje Y de un gráfico de líneas o barras (no podrá graficarla como número). Úsala solo en tarjetas, títulos dinámicos (`fx`) o tablas.

##### 33. Columnas calculadas de día de la semana en español (`WEEKDAY` + `SWITCH`)
- **Para qué sirve:** si `dim_fecha` trae los días en inglés (`Monday`…`Friday`) o no incluye el número del día, puedes crearlos en DAX.
```dax
// En 'dim_fecha'
Dia_Num_DAX = WEEKDAY(dim_fecha[Date], 2)  // 2 => Lunes = 1 ... Domingo = 7

Dia_ES =
SWITCH(
    dim_fecha[Dia_Num_DAX],
    1, "Lunes",
    2, "Martes",
    3, "Miercoles",
    4, "Jueves",
    5, "Viernes",
    6, "Sabado",
    7, "Domingo"
)
```
> **Cuidado:** recuerda seleccionar `Dia_ES` → **Herramientas de columnas → Ordenar por columna → `Dia_Num_DAX`**. El segundo parámetro `2` de `WEEKDAY` es clave (sin él, domingo sería `1` y lunes `2`).

##### 34. Columnas calculadas de mes y año-mes (`FORMAT`)
- **Para qué sirve:** disponer de etiquetas legibles ordenables en ejes mensuales (`"2025-03"` o `"marzo"`).
```dax
// En 'dim_fecha'
Nombre_Mes = FORMAT(dim_fecha[Date], "mmmm")
Anio_Mes = FORMAT(dim_fecha[Date], "yyyy-MM")
```
> **Cuidado:** `Anio_Mes` (`"2024-10"`, `"2025-01"`) ya se ordena cronológicamente de forma natural por ser `YYYY-MM`. En cambio, `Nombre_Mes` (`"enero"`, `"febrero"`…) **requiere** *Ordenar por columna → `Mes`*.

##### 35. Columna calculada de Gap de apertura (y por qué es mejor hacerlo en Spark)
- **Para qué sirve:** calcular la diferencia entre la apertura de hoy y el cierre de la sesión anterior del mismo ticker (`Gap = Open_t - Close_{t-1}`).
```dax
// En 'hechos' — solo si te lo exigen expresamente en DAX
Gap_Apertura_EUR =
VAR TickerActual = hechos[Ticker]
VAR FechaActual = hechos[Date]
VAR FechaAnterior =
    CALCULATE(
        MAX(hechos[Date]),
        FILTER(
            ALL(hechos),
            hechos[Ticker] = TickerActual && hechos[Date] < FechaActual
        )
    )
VAR CierreAnterior =
    CALCULATE(
        MAX(hechos[Close]),
        FILTER(
            ALL(hechos),
            hechos[Ticker] = TickerActual && hechos[Date] = FechaAnterior
        )
    )
RETURN
IF(NOT ISBLANK(CierreAnterior), hechos[Open] - CierreAnterior)
```
> **Cuidado:** esta columna calculada en DAX hace dos búsquedas sobre toda la tabla por cada una de las 19 152 filas (complejidad $O(N^2)$ si no se optimiza con `WINDOW`/`OFFSET`). **Siempre que puedas, calcula el `Gap` en PySpark** en la capa gold con `Window.partitionBy("Ticker").orderBy("Date")` y `F.lag("Close").over(w)`, que tarda milisegundos y mantiene la lógica en el modelo MVC.

---

## 6. Visualizar resultados de clustering (KMeans / GMM) en Power BI

En la Práctica 3/4 y en el examen puede pedirse **exportar las predicciones de KMeans o GaussianMixture** desde Spark y analizarlas visualmente en Power BI.

### 6.1. Qué exportar desde PySpark antes de abrir Power BI

> **Cuidado crítico:** Power BI **NO** puede leer columnas de tipo `VectorUDT` de Spark MLlib (`features`, `scaled_features`, `probability` en GMM). Si intentas cargar un Parquet que contiene vectores, Power Query dará error o mostrará columnas binarias/listas ilegibles.

Antes de exportar, selecciona **solo columnas escalares** (números, fechas y texto). En GMM, si quieres llevar la probabilidad máxima de pertenencia al clúster asignado, extráela antes en Spark:

```python
from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array

# Ejemplo KMeans: quitar columnas de vectores y exportar en 1 fichero
cols_export = [
    "Ticker", "Date", "Sector", "Open", "Close",
    "Retorno_Diario_Pct", "Rango_Dia_Pct", "Volume", "Sentimiento",
    "prediction"
]
(predictions
    .select(*[c for c in cols_export if c in predictions.columns])
    .coalesce(1)
    .write.mode("overwrite")
    .parquet("data/export/ml/kmeans_bbva"))

# Ejemplo GMM: extraer la probabilidad del cluster asignado antes de borrar 'probability'
predictions_gmm = (predictions
    .withColumn("prob_array", vector_to_array("probability"))
    .withColumn("prob_cluster", F.expr("prob_array[prediction]"))
    .drop("features", "scaled_features", "probability", "prob_array"))
predictions_gmm.coalesce(1).write.mode("overwrite").parquet("data/export/ml/gmm_bbva")
```

### 6.2. Cargar y preparar las predicciones en Power BI

1. Importa la carpeta (`data/export/ml/kmeans_bbva`) con el mismo flujo del conector **Carpeta** → filtrar `Extension = ".parquet"` → **Combinar archivos** → quitar `Source.Name` → renombrar consulta a `clusters_kmeans`.
2. **Paso imprescindible en Power Query o Vista de tabla:** cambia el tipo de la columna **`prediction`** a **Texto** (o mantenlo entero pero con **Resumen → No resumir**).
   - **Por qué:** si `prediction` es número con suma activada, Power BI intentará sumar `0 + 1 + 2` o usar un degradado continuo en vez de colores discretos por clúster.
3. Si vas a cruzar las predicciones con el resto del modelo estrella, crea relaciones `*:1` desde `clusters_kmeans[Date]` → `dim_fecha[Date]` y `clusters_kmeans[Ticker]` → `dim_empresa[Ticker]`. Si el clustering es solo de una empresa (p. ej., BBVA) y ya lleva `Open`, `Close` y `Date`, también puedes analizarlo en una página independiente.
4. *(Opcional, muy valorado)* Crea una columna calculada legible tras inspeccionar los centroides:

```dax
Nombre_Cluster =
SWITCH(
    clusters_kmeans[prediction],
    "0", "Cluster 0 — Precio bajo / calma",
    "1", "Cluster 1 — Zona intermedia",
    "2", "Cluster 2 — Maximos / alta actividad",
    "Otro"
)
```

### 6.3. Los 4 visuales clave para presentar un clustering

| Visual | Configuración exacta | Qué permite responder |
|---|---|---|
| **1. Dispersión coloreada por clúster** | **Eje X:** `Open` (No resumir) · **Eje Y:** `Close` (No resumir) · **Valores:** `Date` (o `Ticker`) · **Leyenda:** `prediction` (o `Nombre_Cluster`) | Ver si los grupos están bien separados o se solapan, y si la frontera tiene sentido en el espacio de las features usadas. |
| **2. Tarjetas o barras de tamaño por clúster** | **Eje:** `Nombre_Cluster` · **Valores:** `Sesiones Cluster = COUNTROWS(clusters_kmeans)` y `% Cluster = DIVIDE(COUNTROWS(clusters_kmeans), CALCULATE(COUNTROWS(clusters_kmeans), ALL(clusters_kmeans)))` | Comprobar si los clústeres están equilibrados o si existe un grupo minoritario de días extremos (*outliers*). |
| **3. Tabla de perfil de clústeres (centroides)** | **Filas:** `Nombre_Cluster` · **Valores:** `COUNTROWS`, `AVERAGE(Open)`, `AVERAGE(Close)`, `AVERAGE(Retorno_Diario_Pct)`, `AVERAGE(Rango_Dia_Pct)` (y en GMM `AVERAGE(prob_cluster)`) | Traducir cada número de clúster (`0`, `1`, `2`) a una **interpretación de negocio** (régimen bajista, lateral, alcista; o en GMM, qué certeza media tiene cada grupo). |
| **4. Evolución temporal de los clústeres** | **Gráfico de líneas** o **columnas apiladas**: **Eje X:** `Date` (o `Anio_Mes`) · **Eje Y:** `Close` (o `COUNTROWS`) · **Leyenda:** `Nombre_Cluster` | Ver si los clústeres se concentran en épocas concretas (regímenes de mercado) o se mezclan a lo largo del tiempo. |

> **Cuidado en el gráfico de dispersión de clustering:** en Power BI, si arrastras `Open` al Eje X y `Close` al Eje Y **sin poner un campo en `Valores`** (como `Date` o un índice de fila), Power BI agregará todos los puntos en un solo punto por clúster (el centroide!). Para ver la nube completa de sesiones, arrastra `Date` (o `Ticker` si es clustering por empresa) al campo **Valores**, y selecciona **No resumir** en X e Y si aparecen agregados.

> **Frase de justificación para el informe (clustering):**
> *"Se representa el resultado del clustering mediante un diagrama de dispersión con las variables de entrada en los ejes y el clúster asignado (`prediction`) en la leyenda para verificar visualmente la separación de los grupos, acompañado de una tabla de perfil con las medias por clúster que traduce cada agrupación matemática a un comportamiento interpretable de mercado."*

---

## 7. Receta del examen: dashboard completo en 35 minutos

### 7.1. Cronograma minuto a minuto

| Tramo | Tiempo | Qué hacer exactamente |
|---|---:|---|
| **1. Carga y limpieza** | 0–6 min | Desactivar *Fecha/hora automática*. Crear parámetro `RutaGold` (si hay tiempo; si no, Carpeta directa). Importar las 4 carpetas (`Carpeta → Transformar datos → Extension = ".parquet" → Combinar → quitar Source.Name → tipos → renombrar`). `Cerrar y aplicar`. |
| **2. Modelo en estrella** | 6–10 min | Ir a **Vista de modelo**. Verificar las 3 relaciones `*:1` dirección **Única**. Borrar `dim_empresa → dim_sector` si se autodetectó y activar `hechos → dim_sector`. Cambiar *Resumen* a *No resumir* en `Anio`, `Trimestre`, `Mes`, `Dia_Semana_Num`, `MarketCap`, `Beta`. Ordenar `Dia_Semana` por `Dia_Semana_Num`. |
| **3. Medidas DAX base** | 10–15 min | Crear en `hechos` las 5 medidas núcleo: `Empresas`, `Sesiones`, `Retorno medio %`, `Sentimiento medio`, `VolatilidadMedia` (más las que pida el enunciado: `RANKX`, `TOTALYTD`, `DATEADD`, etc.). Formatear cada una (`0` o `0.00` o `0.00 %`). |
| **4. Visuales e interacciones** | 15–26 min | Montar el lienzo de arriba abajo: (1) fila superior de Tarjetas KPI; (2) panel izquierdo con segmentador de `Ticker` (selección única) y fecha; (3) centro: línea de `Close` con línea de tendencia + barras de efecto viernes; (4) derecha: dispersión/burbujas por sector (o ranking Top 5). Ajustar **Editar interacciones** para que el selector de `Ticker` no altere las tarjetas globales ni el gráfico sectorial. |
| **5. Estética y verificación** | 26–31 min | Aplicar tema limpio (`Vista → Temas`), títulos descriptivos con unidades (`Retorno medio diario (%)`), etiquetas de datos solo donde aporten claridad. Contrastar los 4 números de la tarjeta contra los resultados impresos por tu script de PySpark. |
| **6. Redacción / capturas** | 31–35 min | Guardar `.pbix` en la ruta de entrega del proyecto. Sacar capturas nítidas (Vista de modelo + dashboard) y redactar la justificación breve usando las plantillas de abajo. |

### 7.2. Checklist rápida antes de entregar

- [ ] **Archivo `.pbix` guardado** dentro del proyecto (sin errores de actualización ni rutas rotas si se usa `RutaGold`).
- [ ] **Modelo en estrella limpio:** `hechos` en el centro, 3 relaciones `*:1` activas (línea continua), dirección **Única**, sin copo de nieve.
- [ ] **Sin `Fecha/hora automática`** y sin columnas numéricas de dimensión sumándose (`Anio`, `Mes`, `Dia_Semana_Num` en *No resumir*).
- [ ] **Ejes ordenados correctamente:** `Dia_Semana` de lunes a viernes (no alfabético); rankings ordenados de mayor a menor.
- [ ] **Escala de porcentajes verificada:** `Retorno medio %` muestra `0,10` (no `10,00 %`).
- [ ] **Segmentador de empresa en Selección única** cuando muestra precio `Close`, y sus interacciones desactivadas (`⊘`) sobre los visuales globales.
- [ ] **Cifras contrastadas con Spark:** 36 empresas, 532 sesiones, 19 152 filas, retorno medio ~0,10 %, sentimiento medio ~50,39.
- [ ] **Títulos y unidades claros** en todos los gráficos (nunca dejar títulos automáticos como *"Promedio de Close por Date"*).

### 7.3. Plantillas de texto listas para justificar en el informe

**1. Modelo en estrella:**
> *"Se ha construido un modelo en estrella con la tabla `hechos` en el centro y tres tablas de dimensiones (`dim_empresa`, `dim_fecha` y `dim_sector`) relacionadas directamente con cardinalidad varios a uno (`*:1`) y dirección de filtro única (de dimensión a hecho). Se eliminó la relación autodetectada `dim_empresa → dim_sector` para evitar un esquema en copo de nieve y activar la relación directa. Esta estructura evita duplicar atributos descriptivos en las 19 152 cotizaciones, garantiza la propagación inequívoca de cualquier filtro dimensional a todas las medidas y mantiene consultas rápidas con un único salto."*

**2. Distribución del dashboard (layout):**
> *"El cuadro de mando sigue una lectura jerárquica de arriba abajo y de izquierda a derecha (de lo general a lo concreto): en la banda superior se sitúan las tarjetas KPI con el contexto global del índice; en el lateral izquierdo se agrupan los segmentadores para controlar la vista; en el área central se muestran la evolución temporal del precio (con línea de tendencia) y el comportamiento por día de la semana; y en el lateral derecho se sintetiza la comparación sectorial multidimensional (sentimiento, retorno y volatilidad). Cada visual responde a una única pregunta y se han configurado las interacciones para evitar agregaciones sin sentido (como promediar precios de acciones distintas o filtrar las tarjetas globales al elegir una empresa)."*

**3. Comentario de hallazgos (estructura de 3 líneas):**
> *"[1. Dato observado con cifra]: El sector X presenta el mayor retorno medio (0,22 % diario) frente a la media del IBEX (0,10 %), mientras que Y y Z quedan ligeramente en negativo. [2. Relación o contraste]: Se observa una relación positiva débil entre sentimiento y retorno (los sectores por debajo de 50 tienen retorno nulo o negativo), aunque con alta dispersión interna dentro de sectores como Technology o Utilities. [3. Cautela analítica]: Dado que el horizonte cubre dos años (~532 sesiones), unas pocas jornadas extremas influyen notablemente en las medias, por lo que los patrones deben interpretarse como descriptivos y no como garantía predictiva."*
