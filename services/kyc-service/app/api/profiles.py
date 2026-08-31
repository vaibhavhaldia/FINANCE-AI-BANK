"""
GET /api/v1/kyc/profiles/{vpa}
  — Full risk profile for a VPA: transaction history, aggregates, alert count

GET /api/v1/kyc/profiles/{vpa}/aggregates
  — Daily/weekly/monthly volume and value aggregates

GET /api/v1/kyc/high-risk-vpas
  — Paginated list of VPAs ranked by total alert count + risk score
"""

import logging
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import get_session

logger = logging.getLogger("kyc-service.api.profiles")
router = APIRouter()


@router.get("/profiles/{vpa}")
async def get_vpa_profile(
    vpa: str,
    session: AsyncSession = Depends(get_session),
):
    """
    Full KYC risk profile for a VPA.
    Joins transactions + alerts to build a 360-degree view.
    """
    # Transaction summary
    txn_summary = await session.execute(text("""
        SELECT
            COUNT(*)                                    AS total_txns,
            COUNT(*) FILTER (WHERE state = 'SETTLED')   AS settled,
            COUNT(*) FILTER (WHERE state = 'REVERSED')  AS reversed,
            COUNT(*) FILTER (WHERE state = 'PENDING')   AS pending,
            COALESCE(SUM(amount), 0)                    AS total_volume,
            COALESCE(MAX(amount), 0)                    AS max_single_txn,
            COALESCE(AVG(amount), 0)                    AS avg_amount,
            MIN(initiated_at)                           AS first_seen,
            MAX(initiated_at)                           AS last_seen
        FROM transactions
        WHERE payer_vpa = :vpa OR payee_vpa = :vpa
    """), {"vpa": vpa})
    txn_row = txn_summary.mappings().one_or_none()

    if not txn_row or txn_row["total_txns"] == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No transactions found for VPA '{vpa}'",
        )

    # Alert summary — join via payer_vpa
    alert_summary = await session.execute(text("""
        SELECT
            COUNT(*)                                            AS total_alerts,
            COUNT(*) FILTER (WHERE a.alert_type = 'HIGH_RISK') AS high_risk_count,
            COALESCE(MAX(a.risk_score), 0)                     AS max_risk_score,
            COALESCE(AVG(a.risk_score), 0)                     AS avg_risk_score
        FROM alerts a
        JOIN transactions t ON t.txn_ref_id = a.txn_ref_id
        WHERE t.payer_vpa = :vpa OR t.payee_vpa = :vpa
    """), {"vpa": vpa})
    alert_row = alert_summary.mappings().one_or_none()

    # Counterparty diversity — how many unique VPAs has this VPA transacted with?
    counterparty = await session.execute(text("""
        SELECT COUNT(DISTINCT CASE
            WHEN payer_vpa = :vpa THEN payee_vpa
            ELSE payer_vpa
        END) AS unique_counterparties
        FROM transactions
        WHERE payer_vpa = :vpa OR payee_vpa = :vpa
    """), {"vpa": vpa})
    cp_row = counterparty.mappings().one()

    # Compute risk tier
    max_score = float(alert_row["max_risk_score"] or 0)
    high_risk_count = int(alert_row["high_risk_count"] or 0)

    if max_score >= 0.80 or high_risk_count >= 3:
        risk_tier = "HIGH"
    elif max_score >= 0.50 or high_risk_count >= 1:
        risk_tier = "MEDIUM"
    else:
        risk_tier = "LOW"

    return {
        "vpa": vpa,
        "risk_tier": risk_tier,
        "transaction_summary": {
            "total": int(txn_row["total_txns"]),
            "settled": int(txn_row["settled"]),
            "reversed": int(txn_row["reversed"]),
            "pending": int(txn_row["pending"]),
            "total_volume": float(txn_row["total_volume"]),
            "max_single_txn": float(txn_row["max_single_txn"]),
            "avg_amount": round(float(txn_row["avg_amount"]), 2),
            "first_seen": txn_row["first_seen"].isoformat() if txn_row["first_seen"] else None,
            "last_seen": txn_row["last_seen"].isoformat() if txn_row["last_seen"] else None,
        },
        "alert_summary": {
            "total_alerts": int(alert_row["total_alerts"] or 0),
            "high_risk_count": high_risk_count,
            "max_risk_score": round(max_score, 4),
            "avg_risk_score": round(float(alert_row["avg_risk_score"] or 0), 4),
        },
        "counterparty_diversity": int(cp_row["unique_counterparties"]),
        "rbi_flags": {
            "exceeds_high_value_threshold": float(txn_row["max_single_txn"]) >= settings.rbi_high_value_threshold,
            "exceeds_daily_limit_risk": float(txn_row["total_volume"]) >= settings.rbi_daily_limit,
        },
    }


@router.get("/profiles/{vpa}/aggregates")
async def get_vpa_aggregates(
    vpa: str,
    days: int = Query(default=30, ge=1, le=365),
    session: AsyncSession = Depends(get_session),
):
    """Daily transaction aggregates for a VPA over the last N days."""
    since = datetime.now(timezone.utc) - timedelta(days=days)

    result = await session.execute(text("""
        SELECT
            DATE(initiated_at)          AS txn_date,
            COUNT(*)                    AS txn_count,
            SUM(amount)                 AS daily_volume,
            MAX(amount)                 AS max_amount,
            COUNT(*) FILTER (WHERE state = 'REVERSED') AS reversals
        FROM transactions
        WHERE (payer_vpa = :vpa OR payee_vpa = :vpa)
          AND initiated_at >= :since
        GROUP BY DATE(initiated_at)
        ORDER BY txn_date DESC
    """), {"vpa": vpa, "since": since})

    rows = result.mappings().all()
    return {
        "vpa": vpa,
        "period_days": days,
        "daily_aggregates": [
            {
                "date": str(r["txn_date"]),
                "txn_count": int(r["txn_count"]),
                "daily_volume": float(r["daily_volume"]),
                "max_amount": float(r["max_amount"]),
                "reversals": int(r["reversals"]),
                "rbi_daily_flag": float(r["daily_volume"]) >= settings.rbi_daily_limit,
            }
            for r in rows
        ],
    }


@router.get("/high-risk-vpas")
async def list_high_risk_vpas(
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    """VPAs ranked by alert count and max risk score."""
    result = await session.execute(text("""
        SELECT
            t.payer_vpa                             AS vpa,
            COUNT(a.id)                             AS alert_count,
            MAX(a.risk_score)                       AS max_risk_score,
            SUM(t.amount)                           AS total_volume,
            COUNT(DISTINCT t.txn_ref_id)            AS txn_count
        FROM alerts a
        JOIN transactions t ON t.txn_ref_id = a.txn_ref_id
        GROUP BY t.payer_vpa
        ORDER BY alert_count DESC, max_risk_score DESC
        LIMIT :limit OFFSET :offset
    """), {"limit": limit, "offset": offset})

    rows = result.mappings().all()
    return [
        {
            "vpa": r["vpa"],
            "alert_count": int(r["alert_count"]),
            "max_risk_score": round(float(r["max_risk_score"]), 4),
            "total_volume": float(r["total_volume"]),
            "txn_count": int(r["txn_count"]),
        }
        for r in rows
    ]
