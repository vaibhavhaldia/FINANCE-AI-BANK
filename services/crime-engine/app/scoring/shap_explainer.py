"""
SHAP explainability wrapper.

Uses TreeExplainer (exact, fast for XGBoost) to produce per-feature
Shapley values. We store the top-3 contributors in Postgres for:
  - Regulatory audit (RBI requires explainable AI for credit/fraud decisions)
  - Ops dashboard (why was this flagged?)
  - Model debugging

Public API:
    explainer = ShapExplainer(scorer.booster)
    top3 = explainer.top_contributors(features_array)
    # → [{"feature": "amount_log", "shap_value": 0.42, "direction": "increases_risk"}, ...]
"""

import logging
from typing import Any

import numpy as np
import shap

from app.scoring.features import FEATURE_NAMES

logger = logging.getLogger("crime-engine.shap")


class ShapExplainer:
    def __init__(self, booster) -> None:
        # TreeExplainer is exact (not approximate) for tree models — no sampling noise
        self._explainer = shap.TreeExplainer(booster)
        logger.info("ShapExplainer ready")

    def top_contributors(
        self,
        features: np.ndarray,
        n: int = 3,
    ) -> list[dict[str, Any]]:
        """
        Return the top-n SHAP contributors for a single prediction.

        Args:
            features: shape (1, N_FEATURES) — same array passed to scorer
            n:        number of top contributors to return (default 3)

        Returns:
            List of dicts sorted by abs(shap_value) descending:
            [
              {
                "feature":   "amount_log",
                "shap_value": 0.42,
                "direction":  "increases_risk"   # or "decreases_risk"
              },
              ...
            ]
        """
        try:
            shap_values = self._explainer.shap_values(features)

            # shap_values shape: (1, N_FEATURES) for binary:logistic
            values = shap_values[0] if shap_values.ndim == 2 else shap_values

            contributors = [
                {
                    "feature":    FEATURE_NAMES[i],
                    "shap_value": round(float(values[i]), 6),
                    "direction":  "increases_risk" if values[i] > 0 else "decreases_risk",
                }
                for i in range(len(FEATURE_NAMES))
            ]

            # Sort by absolute contribution, take top-n
            contributors.sort(key=lambda x: abs(x["shap_value"]), reverse=True)
            return contributors[:n]

        except Exception as e:
            logger.warning("SHAP computation failed: %s — returning empty", e)
            return []
