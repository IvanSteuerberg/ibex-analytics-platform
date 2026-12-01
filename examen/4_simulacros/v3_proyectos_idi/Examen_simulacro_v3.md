# Simulacro de examen práctico — Minería de Datos

**Duración:** 45 minutos. **Puntuación:** 4,5 puntos.
**Material:** la hoja de métodos facilitada por la profesora. No se permite el uso de IA.

**Normas**
- Proyecto en PySpark con rutas relativas. La sesión de Spark va en un módulo aparte y la lógica en funciones reutilizables.
- Cada apartado empieza con su comentario y su `print` (`# Ej1-a` / `print("Ej1-a")`).
- Cuando se pida "muestra", imprime únicamente lo que se pide. Las respuestas razonadas se escriben con `print`.
- Se entrega el proyecto completo en `.zip`, de forma que pueda ejecutarse en cualquier ordenador.

## Datos

Descarga del Moodle el fichero `proyectos_idi.json`. Es un fichero JSON Lines (un objeto por línea) con los proyectos de I+D financiados en una convocatoria pública. Cada objeto tiene:

| Campo | Descripción |
|---|---|
| `proyecto_id` | Identificador del proyecto |
| `empresa` | Empresa que lidera el proyecto |
| `region` | Comunidad autónoma |
| `convocatoria` | Objeto con `anio` (año de la convocatoria) y `programa` (nombre del programa) |
| `fecha_inicio` | Fecha de inicio, en formato `dd-MM-yyyy` |
| `duracion_meses` | Duración prevista del proyecto |
| `presupuesto` | Presupuesto total del proyecto (€) |
| `subvencion` | Importe concedido (€) |
| `socios` | Lista con los nombres de las entidades que participan |

## Bloque 1 — Tratamiento de datos (1,75 puntos)

- **Ej1-a (0,5).** Define un `StructType` de forma que se carguen los datos con el tipo correcto en todas sus columnas y carga el fichero con él. Muestra el esquema y 5 filas.
- **Ej1-b (0,75).** Calcula una columna nueva denominada `subvencion_ajustada` que aumente la subvención un 10 % cuando el presupuesto es inferior a 200.000 € y la reduzca un 5 % cuando es superior a 1.000.000 €. En el resto de casos, la subvención no cambia. Muestra 10 filas con el presupuesto, la subvención y la columna nueva.
- **Ej1-c (0,5).** Para cada programa, calcula el número de proyectos, la subvención media y el número medio de socios por proyecto. Ordénalos de mayor a menor subvención media y muéstralos.

## Bloque 2 — Almacenamiento en Delta (1 punto)

- **Ej2-a (0,5).** Guarda los datos del Ej1-a en una tabla Delta. Después, el organismo publica una resolución que anula los proyectos con una duración superior a 48 meses: elimínalos de la tabla y muestra cuántas filas había antes y cuántas quedan.
- **Ej2-b (0,5).** Muestra el historial de la tabla. Recupera la tabla tal y como estaba antes de la anulación, sin perder el registro de lo ocurrido, y comprueba el número de filas.

## Bloque 3 — Aprendizaje no supervisado y MLOps (1,75 puntos)

Se quiere agrupar los proyectos según su perfil usando cuatro variables: `presupuesto`, el porcentaje financiado (`subvencion / presupuesto`), `duracion_meses` y el número de socios.

- **Ej3-a (0,75).** Implementa una búsqueda automatizada de hiperparámetros con Hyperopt para encontrar el número de clusters de KMeans (al menos 5 valores) que mejor agrupa los proyectos. Registra cada intento en MLflow con sus parámetros y su métrica. Fija las semillas y explica en un comentario qué fija cada una. Muestra el número de clusters seleccionado.
- **Ej3-b (0,75).** Crea una tubería completa en Spark ML que integre todos los pasos para ejecutar el modelo de clustering optimizado en el ejercicio anterior. Muestra cuántos proyectos hay en cada cluster y la media de cada variable por cluster.
- **Ej3-c (0,25).** Recupera todas las runs del experimento, ordénalas por la métrica y muestra el id de cada run, sus parámetros y el valor de la métrica.
