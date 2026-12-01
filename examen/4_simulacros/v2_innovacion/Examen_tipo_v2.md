# Examen práctico tipo — Minería de Datos (v2)

**Puntuación:** 4,5 puntos (6 ejercicios × 0,75). Los ejercicios 7 y 8 son opcionales y sirven de repaso.
**Duración orientativa:** 60 min. **Material:** la hoja de métodos. Sin IA.
**Normas:** las de las prácticas (MVC, rutas relativas, `# EjN` + `print("EjN")`, mostrar solo lo que se pide).

## Datos

Descarga del Moodle `innovacion_empresas.json` y `innovacion_2025.json` y cópialos en `examen/4_simulacros/v2_innovacion/datos/`.
*(En el simulacro se "descargan" con `python examen/4_simulacros/v2_innovacion/generar_datos.py`).*

Son ficheros **JSON Lines**: un objeto por línea, con información anual de empresas europeas y su inversión en innovación. Cada objeto tiene:

| Campo | Contenido |
|---|---|
| `empresa_id` | Identificador de la empresa (`E001`…) |
| `nombre` | Nombre comercial |
| `sector` | Sector de actividad |
| `sede` | Objeto con `pais` y `ciudad` |
| `fecha_alta` | Fecha de alta de la empresa, en formato `dd/MM/yyyy` |
| `anio` | Año al que se refieren las cifras |
| `ingresos` | Ingresos del año (M€) |
| `inversion_innovacion` | Inversión en I+D+i del año (M€) |
| `empleados` | Plantilla media del año |
| `patentes` | Patentes registradas en el año |
| `tecnologias` | Lista de tecnologías con las que trabaja |

`innovacion_2025.json` tiene la misma estructura y trae las cifras de 2025 y algunas correcciones de 2024.

## Ejercicios

- **Ej1 (0,75).** Define un `StructType` de forma que los datos se carguen con el tipo correcto en todas sus columnas, incluidas la fecha, el objeto `sede` y la lista `tecnologias`. Carga `innovacion_empresas.json` con él. Muestra el esquema, 5 filas y el número de filas.
- **Ej2 (0,75).** Limpia los datos: elimina las filas duplicadas (muestra cuántas), unifica la escritura del sector (muestra cuántos sectores distintos hay antes y después) y sustituye `sede` por dos columnas, `pais` y `ciudad`. Muestra cuántos nulos hay en cada columna y justifica en un `print` qué haces con ellos.
- **Ej3 (0,75).** Calcula una columna nueva denominada `inversion_innovacion_calculando` que multiplique el valor de `inversion_innovacion` por 2 cuando es inferior a 100 y lo divida por 2 cuando es superior. Muestra un ejemplo de cada caso posible y cuántas filas hay en cada uno.
- **Ej4 (0,75).** Para las cifras de 2024, crea las variables derivadas `intensidad_id` (inversión / ingresos × 100) y `patentes_mil_empleados` (patentes por cada 1000 empleados). Calcula la matriz de correlación de Pearson entre `ingresos`, `inversion_innovacion`, `empleados`, `patentes`, `intensidad_id` y `patentes_mil_empleados`. Indica qué variables son redundantes y cuáles usarías para agrupar las empresas por su perfil innovador, y justifícalo.
- **Ej5 (0,75).** Con las variables elegidas (escaladas) y Hyperopt, busca el mejor algoritmo de clustering, KMeans o GaussianMixture, y el mejor número de clusters (entre 2 y 8). Maximiza la silhouette y registra cada intento en MLflow junto con otra métrica distinta a la silhouette. Fija las semillas. Muestra la configuración elegida y las mejores runs.
- **Ej6 (0,75).** Crea una tubería completa en Spark ML que integre todos los pasos para ejecutar el modelo de clustering optimizado en el ejercicio anterior, desde los datos limpios de 2024. Muestra sus etapas, la silhouette y el perfil medio de cada cluster. Cruza los clusters con el sector e interpreta el resultado. Guarda el modelo, recárgalo y comprueba que predice lo mismo.
- **Ej7 (opcional).** Guarda los datos limpios en Delta. Carga `innovacion_2025.json` y haz un MERGE por empresa y año que inserte las filas nuevas y actualice las corregidas. Muestra las filas antes y después y el historial con las filas insertadas y actualizadas. Asigna un cluster a las empresas de 2025 con el modelo guardado.
- **Ej8 (opcional).** Agrupa las mismas empresas con DBSCAN (scikit-learn) y comenta en qué se diferencia del resultado de KMeans.
