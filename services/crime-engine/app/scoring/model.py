import logging
import os
from pathlib import Path

import numpy as np
import xgboost as xgb

from app.scoring.features import FEATURE_NAMES

logger = logging.getLogger("crime-engine.scorer")

MODEL_PATH = Path(os.getenv("MODEL_PATH", "/app/model/fraud_model.ubj"))
N_FEATURES = len(FEATURE_NAMES)


def _train_synthetic_model() -> xgb.Booster:
    logger.warning(
        "No model file found at %s — training synthetic model.", MODEL_PATH
    )
    rng = np.random.default_rng(42)
    n = 5_000

    # Generate features in REALISTIC ranges matching features.extract() output
    amount_log        = rng.uniform(0, 12.2,  n)   # log1p(0 .. 200000)
    is_round_amount   = rng.integers(0, 2,    n).astype(float)
    is_high_value     = (amount_log > 10.8).astype(float)   # log1p(50000)≈10.82
    same_bank         = rng.integers(0, 2,    n).astype(float)
    payer_suffix_enc  = rng.integers(0, 11,   n).astype(float)
    payee_suffix_enc  = rng.integers(0, 11,   n).astype(float)
    hour_of_day       = rng.integers(0, 24,   n).astype(float)
    is_odd_hour       = ((hour_of_day < 6) | (hour_of_day >= 23)).astype(float)
    day_of_week       = rng.integers(0, 7,    n).astype(float)
    is_weekend        = (day_of_week >= 5).astype(float)
    vpa_len_payer     = rng.integers(8, 25,   n).astype(float)
    vpa_len_payee     = rng.integers(8, 25,   n).astype(float)

    X = np.column_stack([
        amount_log, is_round_amount, is_high_value, same_bank,
        payer_suffix_enc, payee_suffix_enc, hour_of_day, is_odd_hour,
        day_of_week, is_weekend, vpa_len_payer, vpa_len_payee,
    ]).astype(np.float32)

    # Fraud label: high-value + odd-hour + unknown-bank → higher risk
    fraud_score = (
        0.40 * (amount_log / 12.2)
        + 0.25 * is_odd_hour
        + 0.20 * (payer_suffix_enc == 0).astype(float)
        + 0.15 * rng.random(n)
    )
    y = (fraud_score > 0.35).astype(np.float32)

    logger.info("Synthetic label balance: %.1f%% fraud", 100 * y.mean())

    dtrain = xgb.DMatrix(X, label=y, feature_names=FEATURE_NAMES)
    params = {
        "objective": "binary:logistic",
        "eval_metric": "auc",
        "max_depth": 4,
        "eta": 0.1,
        "subsample": 0.8,
        "colsample_bytree": 0.8,
        "tree_method": "hist",
        "seed": 42,
    }
    booster = xgb.train(params, dtrain, num_boost_round=100, verbose_eval=False)

    MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    booster.save_model(str(MODEL_PATH))
    logger.info("Synthetic model saved to %s", MODEL_PATH)
    return booster


class FraudScorer:
    def __init__(self) -> None:
        if MODEL_PATH.exists():
            logger.info("Loading model from %s", MODEL_PATH)
            self._booster = xgb.Booster()
            self._booster.load_model(str(MODEL_PATH))
        else:
            self._booster = _train_synthetic_model()
        logger.info("FraudScorer ready | features=%d", N_FEATURES)

    def predict(self, features: np.ndarray) -> float:
        dmatrix = xgb.DMatrix(features, feature_names=FEATURE_NAMES)
        score = float(self._booster.predict(dmatrix)[0])
        return max(0.0, min(1.0, score))
