"""Rutas relativas centralizadas para el Examen 2."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Datos de entrada (ruta relativa: ../../datos/examen2)
RAW_DATA_DIR = PROJECT_ROOT.parents[1] / "datos" / "examen2"
CONSUMO_ANCHO_CSV = (RAW_DATA_DIR / "consumo_ccaa_ancho.csv").as_posix()
CONSUMO_ACT_CSV = (RAW_DATA_DIR / "consumo_ccaa_actualizacion.csv").as_posix()
CCAA_JSON_PATH = (RAW_DATA_DIR / "ccaa_info.json").as_posix()

# Data Lake local
DATA_DIR = PROJECT_ROOT / "data"
LAKE_DIR = DATA_DIR / "lake"

BRONZE_CONSUMO = (LAKE_DIR / "bronze" / "consumo_ancho").as_posix()
BRONZE_CCAA = (LAKE_DIR / "bronze" / "ccaa").as_posix()

SILVER_CONSUMO = (LAKE_DIR / "silver" / "consumo").as_posix()
SILVER_CCAA = (LAKE_DIR / "silver" / "ccaa").as_posix()

GOLD_HECHO = (LAKE_DIR / "gold" / "hecho_consumo").as_posix()
GOLD_DIM_CCAA = (LAKE_DIR / "gold" / "dim_ccaa").as_posix()
GOLD_DIM_FECHA = (LAKE_DIR / "gold" / "dim_fecha").as_posix()

# Export Parquet para Power BI
EXPORT_DIR = DATA_DIR / "export" / "gold"
EXPORT_HECHO = (EXPORT_DIR / "hecho_consumo").as_posix()
EXPORT_DIM_CCAA = (EXPORT_DIR / "dim_ccaa").as_posix()
EXPORT_DIM_FECHA = (EXPORT_DIR / "dim_fecha").as_posix()

# Tracking local MLflow (SQLite recomendado en MLflow 3.x)
MLRUNS_DIR = PROJECT_ROOT / "mlruns"
MLRUNS_URI = f"sqlite:///{(MLRUNS_DIR / 'mlflow.db').as_posix()}"
MLRUNS_ARTIFACTS_URI = (MLRUNS_DIR / "artifacts").resolve().as_uri()
