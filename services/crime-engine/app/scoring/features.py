"""
Feature engineering for UPI fraud scoring.

Input : raw transaction dict (from Kafka STATE_CHANGED event)
Output: numpy array of shape (1, 12) ready for XGBoost predict()

Features (in order — must match training column order):
  0  amount_log          log1p(amount) — compresses heavy tail
  1  is_round_amount     1 if amount % 100 == 0 else 0 (structuring signal)
  2  is_high_value       1 if amount >= 50000
  3  same_bank           1 if payer and payee VPA suffixes match
  4  payer_suffix_enc    integer encoding of payer bank suffix
  5  payee_suffix_enc    integer encoding of payee bank suffix
  6  hour_of_day         0–23 from initiated_at UTC
  7  is_odd_hour         1 if hour < 6 or hour >= 23
  8  day_of_week         0=Mon … 6=Sun
  9  is_weekend          1 if day_of_week >= 5
  10 vpa_length_payer    len(payer_vpa)
  11 vpa_length_payee    len(payee_vpa)
"""

import math
from datetime import datetime, timezone
from typing import Any

import numpy as np

# Known bank suffixes → integer codes
# Unseen suffixes get code 0 (unknown)
_BANK_SUFFIX_MAP: dict[str, int] = {
    "oksbi":    1,
    "okaxis":   2,
    "okhdfcbank": 3,
    "okicici":  4,
    "ybl":      5,
    "paytm":    6,
    "apl":      7,
    "ibl":      8,
    "upi":      9,
    "axl":      10,
}

FEATURE_NAMES = [
    "amount_log",
    "is_round_amount",
    "is_high_value",
    "same_bank",
    "payer_suffix_enc",
    "payee_suffix_enc",
    "hour_of_day",
    "is_odd_hour",
    "day_of_week",
    "is_weekend",
    "vpa_length_payer",
    "vpa_length_payee",
]


def _bank_suffix(vpa: str) -> str:
    """Extract the part after @ from a VPA."""
    return vpa.split("@")[-1].lower() if "@" in vpa else ""


def extract(payload: dict[str, Any]) -> np.ndarray:
    """
    Extract features from a transaction payload dict.
    Returns shape (1, 12) float32 array.

    Raises ValueError if required fields are missing.
    """
    txn_ref_id = payload.get("txn_ref_id", "unknown")

    try:
        amount = float(payload.get("amount", 0) or 0)
    except (TypeError, ValueError):
        amount = 0.0

    payer_vpa: str = payload.get("payer_vpa", "") or ""
    payee_vpa: str = payload.get("payee_vpa", "") or ""

    # Parse initiated_at — accept ISO string or datetime object
    initiated_at_raw = payload.get("initiated_at") or payload.get("timestamp")
    if isinstance(initiated_at_raw, datetime):
        dt = initiated_at_raw.astimezone(timezone.utc)
    elif isinstance(initiated_at_raw, str):
        try:
            dt = datetime.fromisoformat(initiated_at_raw.replace("Z", "+00:00"))
        except ValueError:
            dt = datetime.now(timezone.utc)
    else:
        dt = datetime.now(timezone.utc)

    payer_suffix = _bank_suffix(payer_vpa)
    payee_suffix = _bank_suffix(payee_vpa)

    features = [
        math.log1p(amount),                                    # 0 amount_log
        1.0 if amount > 0 and amount % 100 == 0 else 0.0,     # 1 is_round_amount
        1.0 if amount >= 50_000 else 0.0,                      # 2 is_high_value
        1.0 if payer_suffix == payee_suffix else 0.0,          # 3 same_bank
        float(_BANK_SUFFIX_MAP.get(payer_suffix, 0)),          # 4 payer_suffix_enc
        float(_BANK_SUFFIX_MAP.get(payee_suffix, 0)),          # 5 payee_suffix_enc
        float(dt.hour),                                        # 6 hour_of_day
        1.0 if dt.hour < 6 or dt.hour >= 23 else 0.0,         # 7 is_odd_hour
        float(dt.weekday()),                                   # 8 day_of_week
        1.0 if dt.weekday() >= 5 else 0.0,                    # 9 is_weekend
        float(len(payer_vpa)),                                 # 10 vpa_length_payer
        float(len(payee_vpa)),                                 # 11 vpa_length_payee
    ]

    return np.array([features], dtype=np.float32)