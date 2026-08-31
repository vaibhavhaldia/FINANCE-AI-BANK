"""
Unit tests for crime-engine feature extraction.
Pure numpy — no DB, no Kafka, no XGBoost required.
"""

import math
from datetime import datetime, timezone

import numpy as np
import pytest
from app.scoring.features import FEATURE_NAMES, extract


def _payload(**overrides):
    base = {
        "txn_ref_id":  "TXN-TEST",
        "payer_vpa":   "alice@oksbi",
        "payee_vpa":   "merchant@ybl",
        "amount":      1000.0,
        "initiated_at": "2024-01-15T14:30:00+00:00",   # Monday 14:30 UTC
    }
    base.update(overrides)
    return base


class TestExtractShape:
    def test_returns_2d_array(self):
        arr = extract(_payload())
        assert arr.ndim == 2
        assert arr.shape == (1, len(FEATURE_NAMES))

    def test_dtype_is_float32(self):
        arr = extract(_payload())
        assert arr.dtype == np.float32


class TestAmountFeatures:
    def test_amount_log_is_log1p(self):
        arr = extract(_payload(amount=1000.0))
        assert arr[0, 0] == pytest.approx(math.log1p(1000.0), rel=1e-5)

    def test_zero_amount(self):
        arr = extract(_payload(amount=0))
        assert arr[0, 0] == pytest.approx(0.0)

    def test_is_round_amount_true(self):
        arr = extract(_payload(amount=5000.0))
        assert arr[0, 1] == 1.0

    def test_is_round_amount_false(self):
        arr = extract(_payload(amount=4999.50))
        assert arr[0, 1] == 0.0

    def test_is_high_value_true(self):
        arr = extract(_payload(amount=50000.0))
        assert arr[0, 2] == 1.0

    def test_is_high_value_false(self):
        arr = extract(_payload(amount=49999.0))
        assert arr[0, 2] == 0.0


class TestVPAFeatures:
    def test_same_bank_true(self):
        arr = extract(_payload(payer_vpa="a@oksbi", payee_vpa="b@oksbi"))
        assert arr[0, 3] == 1.0

    def test_same_bank_false(self):
        arr = extract(_payload(payer_vpa="a@oksbi", payee_vpa="b@ybl"))
        assert arr[0, 3] == 0.0

    def test_known_payer_suffix_encoded(self):
        arr = extract(_payload(payer_vpa="alice@oksbi"))
        assert arr[0, 4] == 1.0   # oksbi → 1

    def test_unknown_suffix_encoded_as_zero(self):
        arr = extract(_payload(payer_vpa="alice@unknownbank"))
        assert arr[0, 4] == 0.0

    def test_vpa_length_payer(self):
        vpa = "alice@oksbi"
        arr = extract(_payload(payer_vpa=vpa))
        assert arr[0, 10] == float(len(vpa))

    def test_vpa_length_payee(self):
        vpa = "merchant@ybl"
        arr = extract(_payload(payee_vpa=vpa))
        assert arr[0, 11] == float(len(vpa))


class TestTimeFeatures:
    def test_hour_of_day(self):
        arr = extract(_payload(initiated_at="2024-01-15T14:30:00+00:00"))
        assert arr[0, 6] == 14.0

    def test_is_odd_hour_false_daytime(self):
        arr = extract(_payload(initiated_at="2024-01-15T14:00:00+00:00"))
        assert arr[0, 7] == 0.0

    def test_is_odd_hour_true_early_morning(self):
        arr = extract(_payload(initiated_at="2024-01-15T03:00:00+00:00"))
        assert arr[0, 7] == 1.0

    def test_is_odd_hour_true_late_night(self):
        arr = extract(_payload(initiated_at="2024-01-15T23:30:00+00:00"))
        assert arr[0, 7] == 1.0

    def test_day_of_week_monday(self):
        arr = extract(_payload(initiated_at="2024-01-15T10:00:00+00:00"))  # Monday
        assert arr[0, 8] == 0.0

    def test_is_weekend_false(self):
        arr = extract(_payload(initiated_at="2024-01-15T10:00:00+00:00"))  # Monday
        assert arr[0, 9] == 0.0

    def test_is_weekend_true(self):
        arr = extract(_payload(initiated_at="2024-01-20T10:00:00+00:00"))  # Saturday
        assert arr[0, 9] == 1.0

    def test_missing_initiated_at_falls_back_gracefully(self):
        payload = _payload()
        del payload["initiated_at"]
        arr = extract(payload)
        assert arr.shape == (1, len(FEATURE_NAMES))   # no crash
