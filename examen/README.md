# Preparación del examen práctico — Minería de Datos

**Empieza por [PLAN_ESTUDIO.md](PLAN_ESTUDIO.md).** Las carpetas están numeradas en el orden en que se usan.

```
examen/
├── PLAN_ESTUDIO.md            ← qué hacer y en qué orden
├── 0_material_oficial/        enunciados P0–P3, preguntas de la profesora, notas del examen
├── 1_p3_explicada/            la P3 contada desde cero + su código mínimo sin MVC
├── 2_preguntas_profe/         las 16 preguntas: enunciados, datos, pistas y solución ejecutable
├── 3_repaso_por_tema/         guías y ejercicios graduados (Spark + Delta, Power BI, ML)
└── 4_simulacros/              exámenes completos para cronometrarse
```

| Carpeta | Contenido |
|---|---|
| [0_material_oficial/](0_material_oficial/) | `P0..P3_Enunciado.pdf`, `Preguntas_de_examen.pdf`, `notas-examen.txt`, `notas-P1-powerbi.txt` (cargar la gold en Power BI) y `texto_extraido/` (texto plano de los enunciados y la teoría, para buscar) |
| [1_p3_explicada/](1_p3_explicada/) | [P3_explicada.md](1_p3_explicada/P3_explicada.md): ideas, código mínimo, qué hizo Álvaro en cada ejercicio y autoevaluación |
| [2_preguntas_profe/](2_preguntas_profe/) | [enunciados.md](2_preguntas_profe/enunciados.md) (con pistas y salidas de referencia), [preparar_datos.py](2_preguntas_profe/preparar_datos.py) (crea los JSON), [soluciones.py](2_preguntas_profe/soluciones.py) |
| [3_repaso_por_tema/](3_repaso_por_tema/) | `01_` Spark + Delta, `02_` Power BI, `03_` ML; cada tema con guía y ejercicios. Escritos con MVC: quédate con el contenido |
| [4_simulacros/](4_simulacros/) | `v3_proyectos_idi` (45 min, el más realista, solo enunciado) · `v2_innovacion` (60 min, con datos y solución) · `v1_tipo_10pts` (bloques por práctica, con solución) · `antiguos_2h_con_mvc` (formato antiguo de 2 h con MVC) |

## Lo que sabemos del examen

- 4,5 puntos, ejercicios encadenados de unos 0,75 puntos. **No hace falta MVC.**
- Datos en un formato que **no es CSV** y con estructura distinta a la de las prácticas → `StructType`.
- Clustering con **KMeans o GaussianMixture** + Pipeline + Hyperopt + MLflow. DBSCAN no.
- La lista de la profesora incluye preguntas de **Power BI**.

## Ejecutar las soluciones

Siempre desde la raíz del repo y con el entorno `aplicacion2026`:

```powershell
python examen/2_preguntas_profe/preparar_datos.py
```

```powershell
python examen/2_preguntas_profe/soluciones.py
```

```powershell
python examen/4_simulacros/v2_innovacion/solucion/main.py
```

```powershell
python examen/4_simulacros/v1_tipo_10pts/solucion/bloque1_spark.py
```

Las salidas (tablas Delta, `mlruns`) se escriben en la carpeta `salida/` de cada ejercicio, nunca en el lake de las prácticas.

Las carpetas `salida/` y `datos/` no se suben a git. Tras clonar, los datos se recrean con su script:

```powershell
python examen/2_preguntas_profe/preparar_datos.py
```

```powershell
python examen/4_simulacros/v2_innovacion/generar_datos.py
```

```powershell
python examen/4_simulacros/antiguos_2h_con_mvc/datos/generar_datos.py
```
