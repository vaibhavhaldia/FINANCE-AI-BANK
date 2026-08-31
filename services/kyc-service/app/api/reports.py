"""
GET /api/v1/kyc/reports/rbi-exception
  — Generates an RBI STR (Suspicious Transaction Report) exception list:
    all transactions with HIGH_RISK alerts in the given date window,
    sorted by risk_score desc, with SHAP explanations inlined.

This endpoint is what a compliance officer exports before filing with FIU-IND.
"""

import logging
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session

logger = logging.getLogger("kyc-service.api.reports")
router = APIRouter()


@router.get("/reports/rbi-exception")
async def rbi_exception_report(
    days: int = Query(default=7, ge=1, le=90, description="Lookback window in days"),
    alert_type: str = Query(default="HIGH_RISK", description="HIGH_RISK or MEDIUM_RISK"),
    limit: int = Query(default=100, ge=1, le=500),
    session: AsyncSession = Depends(get_session),
):
    """
    RBI Suspicious Transaction Report (STR) exception list.

    Returns transactions flagged by the crime engine within the lookback window,
    enriched with payer/payee VPA, amount, SHAP explanation, and audit metadata.

    Compliance teams export this as input to FIU-IND filing.
    """
    since = datetime.now(timezone.utc) - timedelta(days=days)

    result = await session.execute(text("""
        SELECT
            a.id                        AS alert_id,
            a.txn_ref_id,
            a.alert_type,
            a.risk_score,
            a.shap_values,
            a.created_at                AS flagged_at,
            t.payer_vpa,
            t.payee_vpa,
            t.amount,
            t.currency,
            t.state                     AS txn_state,
            t.initiated_at,
            t.settled_at
        FROM alerts a
        JOIN transactions t ON t.txn_ref_id = a.txn_ref_id
        WHERE a.alert_type = :alert_type
          AND a.created_at >= :since
        ORDER BY a.risk_score DESC
        LIMIT :limit
    """), {"alert_type": alert_type, "since": since, "limit": limit})

    rows = result.mappings().all()

    records = []
    for r in rows:
        shap_data = r["shap_values"] or {}
        top_contributors = shap_data.get("top_contributors", [])

        records.append({
            "alert_id":         str(r["alert_id"]),
            "txn_ref_id":       r["txn_ref_id"],
            "alert_type":       r["alert_type"],
            "risk_score":       round(float(r["risk_score"]), 4),
            "flagged_at":       r["flagged_at"].isoformat(),
            "payer_vpa":        r["payer_vpa"],
            "payee_vpa":        r["payee_vpa"],
            "amount":           float(r["amount"]),
            "currency":         r["currency"],
            "txn_state":        r["txn_state"],
            "initiated_at":     r["initiated_at"].isoformat(),
            "settled_at":       r["settled_at"].isoformat() if r["settled_at"] else None,
            "explainability": {
                "top_risk_factors": top_contributors,
                "model":            "XGBoost-synthetic-v1",
                "framework":        "SHAP-TreeExplainer",
            },
            "rbi_str_ready":    True,
        })

    return {
        "report_type":      "RBI_STR_EXCEPTION",
        "generated_at":     datetime.now(timezone.utc).isoformat(),
        "lookback_days":    days,
        "alert_type_filter": alert_type,
        "total_records":    len(records),
        "records":          records,
    }
