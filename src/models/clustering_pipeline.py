from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from src.config.ml_config import FEATURES_OPEN_CLOSE, SEED_MODEL

class ClusteringPipelineModel:

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def cargar_features(self, df_gold: DataFrame, ticker: str, columnas: list = None) -> DataFrame:
        columnas = columnas or FEATURES_OPEN_CLOSE
        return (df_gold.filter(F.col("Ticker") == ticker)
                .select("Ticker", "Date", *columnas)
                .dropna()
                .orderBy("Date")
        )

    def build_pipeline(self, k: int, columnas: list = None, seed: int = SEED_MODEL) -> Pipeline:
        columnas = columnas or FEATURES_OPEN_CLOSE
        assembler = VectorAssembler(inputCols=columnas, outputCol="features")
        scaler = StandardScaler(inputCol="features", outputCol="scaled_features", withMean=True, withStd=True)
        kmeans = KMeans(featuresCol="scaled_features", predictionCol="prediction", k=int(k), seed=seed)
        return Pipeline(stages=[assembler, scaler, kmeans])

    def train(self, df: DataFrame, k: int, columnas: list = None, seed: int = SEED_MODEL) -> PipelineModel:
        return self.build_pipeline(k, columnas, seed).fit(df)