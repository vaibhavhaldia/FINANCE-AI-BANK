"""
Population Stability Index (PSI) drift detector.

PSI measures how much a feature's distribution has shifted between
a baseline (training data) and the current live window.

  PSI < 0.10  → no significant shift
  PSI 0.10–0.20 → moderate shift, monitor
  PSI >= 0.20 → significant drift, retrain signal

Formula:
  PSI = Σ (actual% - expected%) * ln(actual% / expected%)

We track a rolling window of the last N scored transactions in memory.
In production this would be persisted to Postgres / a feature store.
"""

import logging
import math
from collections import deque
from typing import Any

import numpy as np

from app.scoring.features import FEATURE_NAMES

logger = logging.getLogger("crime-engine.drift")

N_BINS = 10
WINDOW_SIZE = 500       # transactions to keep in rolling window
MIN_SAMPLES = 50        # minimum before PSI is meaningful


class PSIDetector:
    """
    Tracks a rolling window of feature vectors and computes PSI
    against a baseline distribution captured at startup.
    """

    def __init__(self) -> None:
        self._window: deque[np.ndarray] = deque(maxlen=WINDOW_SIZE)
        self._baseline: np.ndarray | None = None   # shape (N, N_FEATURES)
        self._baseline_size = 0

    def set_baseline(self, features: np.ndarray) -> None:
        """
        Set the baseline distribution from synthetic/historical data.
        Called once at startup.
        """
        self._baseline = features
        self._baseline_size = len(features)
        logger.info(
            "PSI baseline set | samples=%d | features=%d",
            self._baseline_size, features.shape[1],
        )

    def observe(self, features: np.ndarray) -> None:
        """Add a scored transaction's feature vector to the rolling window."""
        self._window.append(features[0])   # features is (1, N) — store the row

    def compute_psi(self) -> dict[str, Any]:
        """
        Compute PSI for each feature between baseline and current window.

        Returns dict:
          {
            "feature_psi": {"amount_log": 0.03, ...},
            "max_psi":      0.07,
            "max_feature":  "amount_log",
            "drift_detected": False,
            "window_size":  142,
          }
        Returns empty result if insufficient data.
        """
        if self._baseline is None or len(self._window) < MIN_SAMPLES:
            return {
                "feature_psi":    {},
                "max_psi":        0.0,
                "max_feature":    None,
                "drift_detected": False,
                "window_size":    len(self._window),
                "note":           f"Need {MIN_SAMPLES} samples, have {len(self._window)}",
            }

        current = np.array(list(self._window))   # shape (window_size, N_FEATURES)
        result: dict[str, float] = {}

        for i, name in enumerate(FEATURE_NAMES):
            psi = _psi_single(self._baseline[:, i], current[:, i])
            result[name] = round(psi, 6)

        max_feature = max(result, key=lambda k: result[k])
        max_psi = result[max_feature]

        from app.config import settings
        drift = max_psi >= settings.psi_threshold

        if drift:
            logger.warning(
                "PSI drift detected | feature=%s | psi=%.4f | threshold=%.2f",
                max_feature, max_psi, settings.psi_threshold,
            )

        return {
            "feature_psi":    result,
            "max_psi":        max_psi,
            "max_feature":    max_feature,
            "drift_detected": drift,
            "window_size":    len(self._window),
        }


def _psi_single(expected: np.ndarray, actual: np.ndarray, n_bins: int = N_BINS) -> float:
    """Compute PSI between two 1-D arrays."""
    # Build bin edges from the expected (baseline) distribution
    min_val = float(np.min(expected))
    max_val = float(np.max(expected))

    if max_val == min_val:
        return 0.0   # constant feature — no drift possible

    edges = np.linspace(min_val, max_val, n_bins + 1)
    edges[-1] += 1e-9   # ensure max value falls inside last bin

    exp_counts = np.histogram(expected, bins=edges)[0]
    act_counts = np.histogram(actual,   bins=edges)[0]

    # Convert to proportions, add small epsilon to avoid log(0)
    eps = 1e-6
    exp_pct = (exp_counts / len(expected)) + eps
    act_pct = (act_counts / len(actual))   + eps

    psi = float(np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct)))
    return max(0.0, psi)
