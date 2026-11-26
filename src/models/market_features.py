"""Módulo de ingeniería de características y análisis de correlaciones sobre la capa gold."""
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.config.ml_config import COLS_CORRELACION, FEATURES_MERCADO


class MarketFeaturesModel:
    """Calcula variables de comportamiento bursátil, correlaciones y features de mercado."""

    def __init__(self, spark: SparkSession):
        """Inicializa el modelo con la sesión activa de Spark.

        Parámetros:
            spark (SparkSession): sesión de Spark compartida por la aplicación,
                por ejemplo ``get_spark_session()``.
        """
        # Guardamos la referencia a SparkSession para mantener el patrón de los modelos
        self.spark = spark

    def agregar_variables_mercado(self, df_gold: DataFrame) -> DataFrame:
        """Añade las variables intradía Return, RangeLow y RangeOpen sobre la tabla gold.

        Parámetros:
            df_gold (DataFrame): DataFrame de Spark leído desde ``hecho_cotizacion``
                con columnas ``Open``, ``High``, ``Low`` y ``Close``.

        Devuelve:
            DataFrame: copia del DataFrame original con las tres nuevas columnas numéricas.
        """
        # Return mide la rentabilidad intradía relativa al precio de apertura: (Close - Open) / Open
        col_return = F.when(
            F.col("Open") > 0,
            (F.col("Close") - F.col("Open")) / F.col("Open"),
        )
        # RangeLow mide la amplitud máxima de la sesión respecto al mínimo: (High - Low) / Low
        col_range_low = F.when(
            F.col("Low") > 0,
            (F.col("High") - F.col("Low")) / F.col("Low"),
        )
        # RangeOpen mide la amplitud máxima de la sesión respecto a la apertura: (High - Low) / Open
        col_range_open = F.when(
            F.col("Open") > 0,
            (F.col("High") - F.col("Low")) / F.col("Open"),
        )
        # Añadimos las tres columnas derivadas preservando el resto de columnas de gold
        return (
            df_gold
            .withColumn("Return", col_return)
            .withColumn("RangeLow", col_range_low)
            .withColumn("RangeOpen", col_range_open)
        )

    def matriz_correlacion(self, df: DataFrame, columnas: list = None) -> tuple:
        """Calcula la matriz de correlación de Pearson con VectorAssembler y Correlation.

        Parámetros:
            df (DataFrame): DataFrame con las variables de mercado ya calculadas.
            columnas (list, opcional): lista de nombres de columnas numéricas a correlacionar;
                por defecto usa ``COLS_CORRELACION``.

        Devuelve:
            tuple: ``(matriz, cols, n_filas)`` donde ``matriz`` es un ``np.ndarray`` cuadrado,
                ``cols`` es la lista de columnas en el mismo orden y ``n_filas`` el total de
                filas válidas (sin nulos) usadas en el cálculo.
        """
        # Si no se especifican columnas, usamos la lista estándar definida en ml_config.py
        cols = columnas or COLS_CORRELACION
        # Descartamos explícitamente filas con nulos (p. ej. las 900 filas sin Sentimiento)
        df_limpio = df.select(*cols).dropna()
        # Contamos exactamente cuántas observaciones válidas entran en la correlación
        n_filas = df_limpio.count()
        # VectorAssembler agrupa todas las columnas escalares en un único vector por fila
        assembler = VectorAssembler(inputCols=cols, outputCol="corr_features")
        # Transformamos el DataFrame limpio para generar la columna vectorial "corr_features"
        df_vec = assembler.transform(df_limpio)
        # Correlation.corr devuelve un DataFrame de 1 fila con la DenseMatrix en la primera celda
        matriz_spark = Correlation.corr(df_vec, "corr_features", method="pearson").head()[0]
        # Convertimos la matriz densa de Spark a array de NumPy para formatearla fácilmente
        return matriz_spark.toArray(), cols, n_filas

    def correlacion_diaria(self, df: DataFrame, col_x: str = "Sentimiento", col_y: str = "Return") -> tuple:
        """Calcula la correlación lineal de Pearson entre dos columnas a nivel diario sin agrupar.

        Parámetros:
            df (DataFrame): DataFrame empresa-día con ``Sentimiento`` y ``Return``.
            col_x (str): primera columna numérica (por defecto ``"Sentimiento"``).
            col_y (str): segunda columna numérica (por defecto ``"Return"``).

        Devuelve:
            tuple: ``(r, n_usadas, n_total)`` con el coeficiente de Pearson, filas válidas y filas totales.
        """
        # Contamos el total de filas de partida antes de filtrar los nulos de Sentimiento
        n_total = df.count()
        # Descartamos de forma explícita las filas donde falte cualquiera de las dos columnas
        df_limpio = df.select(col_x, col_y).dropna()
        # Contamos las filas efectivas que participan en el cálculo de Pearson
        n_usadas = df_limpio.count()
        # stat.corr calcula directamente la correlación de Pearson entre ambas columnas
        r = df_limpio.stat.corr(col_x, col_y)
        return float(r), n_usadas, n_total

    def resumen_mensual_sector(self, df: DataFrame) -> DataFrame:
        """Agrupa por Sector y año-mes calculando RetMedioMes y SentMedioMes.

        Parámetros:
            df (DataFrame): DataFrame empresa-día con ``Sector``, ``Date``, ``Return`` y ``Sentimiento``.

        Devuelve:
            DataFrame: tabla con una fila por ``(Sector, Mes)`` ordenada cronológicamente,
                con columnas ``Sector``, ``Mes``, ``RetMedioMes`` y ``SentMedioMes``.
        """
        # Excluimos filas sin Sentimiento o sin Return para no generar medias mensuales nulas
        df_valido = df.select("Sector", "Date", "Return", "Sentimiento").dropna()
        # Extraemos el año-mes en formato ISO "yyyy-MM" para agrupar y ordenar cronológicamente
        df_con_mes = df_valido.withColumn("Mes", F.date_format(F.col("Date"), "yyyy-MM"))
        # Agregamos todas las empresas y días de un mismo sector y mes en una única fila
        return (
            df_con_mes.groupBy("Sector", "Mes")
            .agg(
                F.avg("Return").alias("RetMedioMes"),
                F.avg("Sentimiento").alias("SentMedioMes"),
            )
            .orderBy("Sector", "Mes")
        )

    def correlacion_mensual_sector(self, df_mensual: DataFrame) -> dict:
        """Evalúa la correlación contemporánea (mismo mes) y predictiva (mes siguiente) por sector.

        Parámetros:
            df_mensual (DataFrame): tabla agregada con columnas ``Sector``, ``Mes``,
                ``RetMedioMes`` y ``SentMedioMes``.

        Devuelve:
            dict: diccionario con ``r_mismo_mes``, ``n_mismo_mes``, ``r_mes_siguiente`` y
                ``n_mes_siguiente``.
        """
        # Número total de grupos sector-mes con datos de sentimiento y retorno
        n_mismo_mes = df_mensual.count()
        # Correlación contemporánea: SentMedioMes del mes t frente a RetMedioMes del mismo mes t
        r_mismo_mes = df_mensual.stat.corr("SentMedioMes", "RetMedioMes")
        # Definimos una ventana particionada por Sector y ordenada por Mes para desplazar al mes siguiente
        ventana_sector = Window.partitionBy("Sector").orderBy("Mes")
        # lead(..., 1) trae a la fila del mes t el RetMedioMes del mes t+1 dentro del mismo sector
        df_siguiente = df_mensual.withColumn(
            "RetMedioMesSiguiente",
            F.lead("RetMedioMes", 1).over(ventana_sector),
        )
        # El último mes de cada sector no tiene mes siguiente (lead es null): lo descartamos
        df_siguiente_valido = df_siguiente.filter(F.col("RetMedioMesSiguiente").isNotNull())
        # Contamos cuántos pares (mes t, mes t+1) quedan disponibles
        n_mes_siguiente = df_siguiente_valido.count()
        # Correlación predictiva: si el SentMedioMes de un mes anticipa el RetMedioMes del siguiente
        r_mes_siguiente = df_siguiente_valido.stat.corr("SentMedioMes", "RetMedioMesSiguiente")
        return {
            "r_mismo_mes": float(r_mismo_mes),
            "n_mismo_mes": n_mismo_mes,
            "r_mes_siguiente": float(r_mes_siguiente),
            "n_mes_siguiente": n_mes_siguiente,
        }

    def preparar_features_mercado(self, df_gold: DataFrame, columnas: list = None) -> DataFrame:
        """Prepara el dataset completo de empresa-día con features no redundantes para clustering.

        Calcula ``Return``, ``RangeLow``, ``RangeOpen`` y ``LogVolumeRel`` (log1p del volumen
        dividido por la media histórica de cada empresa) usando todas las filas válidas de gold.

        Parámetros:
            df_gold (DataFrame): tabla gold ``hecho_cotizacion`` completa.
            columnas (list, opcional): columnas finales de features; por defecto ``FEATURES_MERCADO``.

        Devuelve:
            DataFrame: DataFrame con ``Sector``, ``Date``, ``Ticker`` y las columnas de features
                seleccionadas, sin nulos y ordenado por ``Date`` y ``Ticker``.
        """
        # Seleccionamos las features objetivo del clustering de mercado si no se pasan otras
        cols = columnas or FEATURES_MERCADO
        # Añadimos Return, RangeLow y RangeOpen sobre todas las filas de gold
        df_base = self.agregar_variables_mercado(df_gold)
        # Ventana por Ticker para calcular el volumen medio de cada empresa por separado
        ventana_ticker = Window.partitionBy("Ticker")
        # Media histórica de volumen de la empresa (evita comparar volumen bruto entre grandes y pequeñas)
        vol_medio_ticker = F.avg("Volume").over(ventana_ticker)
        # Ratio relativo respecto a la media de su propia empresa (1.0 = día normal de negociación)
        vol_relativo = F.when(vol_medio_ticker > 0, F.col("Volume") / vol_medio_ticker).otherwise(F.lit(0.0))
        # log1p suaviza picos extremos de volumen manteniendo el cero en cero para KMeans y GMM
        df_completo = df_base.withColumn("LogVolumeRel", F.log1p(vol_relativo))
        # Conservamos Sector, Date y Ticker como metadatos de análisis y descartamos posibles nulos
        return (
            df_completo.select("Sector", "Date", "Ticker", *cols)
            .dropna()
            .orderBy("Date", "Ticker")
        )
