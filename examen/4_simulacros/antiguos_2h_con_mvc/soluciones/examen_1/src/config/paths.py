"""Rutas relativas centralizadas para el Examen 1."""
from pathlib import Path

# Raíz de esta solución: examen/4_simulacros/antiguos_2h_con_mvc/soluciones/examen_1
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Datos de entrada compartidos (ruta relativa: ../../datos/examen1)
RAW_DATA_DIR = PROJECT_ROOT.parents[1] / "datos" / "examen1"
PRECIOS_CSV_PATH = (RAW_DATA_DIR / "precios_ibex_sintetico.csv").as_posix()
SENTIMIENTO_CSV_PATH = (RAW_DATA_DIR / "sentimiento_ibex.csv").as_posix()
COMPANIES_JSON_PATH = (RAW_DATA_DIR / "companies.json").as_posix()

# Data Lake local (dentro de esta solución)
DATA_DIR = PROJECT_ROOT / "data"
LAKE_DIR = DATA_DIR / "lake"

BRONZE_PRECIOS = (LAKE_DIR / "bronze" / "precios").as_posix()
BRONZE_SENTIMIENTO = (LAKE_DIR / "bronze" / "sentimiento").as_posix()

SILVER_PRECIOS = (LAKE_DIR / "silver" / "precios").as_posix()
SILVER_SENTIMIENTO = (LAKE_DIR / "silver" / "sentimiento").as_posix()
SILVER_EMPRESAS = (LAKE_DIR / "silver" / "empresas").as_posix()

GOLD_HECHO = (LAKE_DIR / "gold" / "hecho_cotizacion").as_posix()
GOLD_DIM_EMPRESA = (LAKE_DIR / "gold" / "dim_empresa").as_posix()
GOLD_DIM_FECHA = (LAKE_DIR / "gold" / "dim_fecha").as_posix()

FEATURES_BBVA = (LAKE_DIR / "features" / "bbva").as_posix()

# Export Parquet para Power BI
EXPORT_DIR = DATA_DIR / "export" / "gold"
EXPORT_HECHO = (EXPORT_DIR / "hecho_cotizacion").as_posix()
EXPORT_DIM_EMPRESA = (EXPORT_DIR / "dim_empresa").as_posix()
EXPORT_DIM_FECHA = (EXPORT_DIR / "dim_fecha").as_posix()

# Tracking local de MLflow (SQLite recomendado en MLflow 3.x)
MLRUNS_DIR = PROJECT_ROOT / "mlruns"
MLRUNS_URI = f"sqlite:///{(MLRUNS_DIR / 'mlflow.db').as_posix()}"
MLRUNS_ARTIFACTS_URI = (MLRUNS_DIR / "artifacts").resolve().as_uri()
