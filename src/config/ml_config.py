import os, random
import numpy as np

SEED_MODEL = 42
TICKER_BBVA = "BBVA.MC"
TICKER_SANTANDER = "SAN.MC"
FEATURES_OPEN_CLOSE = ["Open", "Close"]


def fijar_seed(seed: int = SEED_MODEL):
    random.seed(seed)
    np.random.seed(seed)