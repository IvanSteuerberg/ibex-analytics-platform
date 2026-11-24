from pyspark.sql import SparkSession
from src.views.console_view import ConsoleView
from src.views.ml_view import MLView
from src.config.ml_config import fijar_seed

class MLController:

    TICKER_BBVA = "BBVA.MC"

    def __init__(self, spark: SparkSession):
        fijar_seed()
        self.spark = spark
        self.console = ConsoleView()

    def ejecutar_ej1(self):
        return