"""Rutas relativas centralizadas para el Examen 3."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Datos de entrada (ruta relativa: ../../datos/examen3)
RAW_DATA_DIR = PROJECT_ROOT.parents[1] / "datos" / "examen3"
LECTURAS_Q1_CSV = (RAW_DATA_DIR / "lecturas_sensores_q1.csv").as_posix()
LECTURAS_Q2_CSV = (RAW_DATA_DIR / "lecturas_sensores_q2_nuevo_esquema.csv").as_posix()
CATALOGO_JSON = (RAW_DATA_DIR / "catalogo_sensores.json").as_posix()
ZONAS_CSV = (RAW_DATA_DIR / "zonas_ciudad.csv").as_posix()

# Data Lake local
DATA_DIR = PROJECT_ROOT / "data"
LAKE_DIR = DATA_DIR / "lake"

BRONZE_LECTURAS = (LAKE_DIR / "bronze" / "lecturas").as_posix()
BRONZE_SENSORES = (LAKE_DIR / "bronze" / "sensores").as_posix()
BRONZE_ZONAS = (LAKE_DIR / "bronze" / "zonas").as_posix()

SILVER_LECTURAS = (LAKE_DIR / "silver" / "lecturas").as_posix()
SILVER_SENSORES = (LAKE_DIR / "silver" / "sensores").as_posix()
SILVER_ZONAS = (LAKE_DIR / "silver" / "zonas").as_posix()

GOLD_HECHO = (LAKE_DIR / "gold" / "hecho_lectura").as_posix()
GOLD_DIM_SENSOR = (LAKE_DIR / "gold" / "dim_sensor").as_posix()
GOLD_DIM_ZONA = (LAKE_DIR / "gold" / "dim_zona").as_posix()
GOLD_DIM_FECHA = (LAKE_DIR / "gold" / "dim_fecha").as_posix()

FEATURES_SENSORES = (LAKE_DIR / "features" / "sensores").as_posix()

# Export Parquet para Power BI
EXPORT_DIR = DATA_DIR / "export" / "gold"
EXPORT_HECHO = (EXPORT_DIR / "hecho_lectura").as_posix()
EXPORT_DIM_SENSOR = (EXPORT_DIR / "dim_sensor").as_posix()
EXPORT_DIM_ZONA = (EXPORT_DIR / "dim_zona").as_posix()
EXPORT_DIM_FECHA = (EXPORT_DIR / "dim_fecha").as_posix()
EXPORT_CLUSTERS = (EXPORT_DIR / "predicciones_clusters").as_posix()

# Tracking local MLflow (SQLite recomendado en MLflow 3.x)
MLRUNS_DIR = PROJECT_ROOT / "mlruns"
MLRUNS_URI = f"sqlite:///{(MLRUNS_DIR / 'mlflow.db').as_posix()}"
MLRUNS_ARTIFACTS_URI = (MLRUNS_DIR / "artifacts").resolve().as_uri()
