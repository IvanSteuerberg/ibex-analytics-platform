"""Rutas del proyecto centralizadas con pathlib para evitar rutas absolutas escritas a mano."""
from pathlib import Path

# Raíz del proyecto calculada dinámicamente (3 niveles arriba: src/config/paths.py -> raíz)
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Directorios base de datos del proyecto
DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
LAKE_DIR = DATA_DIR / "lake"

# Rutas del data lake en formato POSIX (compatible tanto en Linux como en Windows con Spark)
BRONZE_PATH = (LAKE_DIR / "bronze").as_posix()
BRONZE_PATH_SENTIMIENTO = (LAKE_DIR / "bronze" / "sentimiento").as_posix()
BRONZE_PATH_IBEX = (LAKE_DIR / "bronze" / "ibex").as_posix()
SILVER_PATH = (LAKE_DIR / "silver").as_posix()
GOLD_PATH = (LAKE_DIR / "gold").as_posix()
COMPANIES_JSON_PATH = RAW_DATA_DIR / "companies.json"
SENTIMIENTO_CSV_PATH = (RAW_DATA_DIR / "sentimiento_ibex.csv").as_posix()
SILVER_PATH_SENTIMIENTO = (LAKE_DIR / "silver" / "sentimiento").as_posix()
BRONZE_PATH_EMPRESA = (LAKE_DIR / "bronze" / "empresa").as_posix()
SILVER_PATH_EMPRESA = (LAKE_DIR / "silver" / "empresa").as_posix()
SILVER_PATH_IBEX = (LAKE_DIR / "silver" / "ibex").as_posix()

# Tablas Delta de la capa gold (modelo estrella de Práctica 2)
GOLD_PATH_HECHO = (LAKE_DIR / "gold" / "hecho_cotizacion").as_posix()
GOLD_PATH_DIM_EMPRESA = (LAKE_DIR / "gold" / "dim_empresa").as_posix()
GOLD_PATH_DIM_SECTOR = (LAKE_DIR / "gold" / "dim_sector").as_posix()
GOLD_PATH_DIM_FECHA = (LAKE_DIR / "gold" / "dim_fecha").as_posix()

# Directorio y rutas de exportación en Parquet único para consumo en Power BI
EXPORT_DIR = DATA_DIR / "export" / "gold"
EXPORT_PATH_HECHO = (EXPORT_DIR / "hecho_cotizacion").as_posix()
EXPORT_PATH_DIM_EMPRESA = (EXPORT_DIR / "dim_empresa").as_posix()
EXPORT_PATH_DIM_SECTOR = (EXPORT_DIR / "dim_sector").as_posix()
EXPORT_PATH_DIM_FECHA = (EXPORT_DIR / "dim_fecha").as_posix()

# --- Práctica 3 (MLOps) ---
# Carpeta Delta donde el Feature Store persiste cada versión de las features
FEATURES_PATH = (LAKE_DIR / "features").as_posix()
# URI file:// de MLflow calculada desde la raíz del proyecto para guardar runs localmente en mlruns/
MLFLOW_TRACKING_URI = (PROJECT_ROOT / "mlruns").as_uri()
