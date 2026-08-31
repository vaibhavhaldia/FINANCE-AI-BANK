"""
FastAPI router — /api/v1/transactions
Handles inbound UPI transaction requests.

POST  /api/v1/transactions          → initiate a transaction
GET   /api/v1/transactions/{ref}    → fetch current state
GET   /api/v1/transactions          → paginated list with optional state filter
"""

import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models.transaction import AuditLog, Transaction
from app.producers.transaction import publish_transaction_initiated
from app.schemas.transaction import (
    CreateTransactionRequest,
    CreateTransactionResponse,
    TransactionResponse,
)
from app.schemas.transaction import VALID_STATES

logger = logging.getLogger("payment-engine.api.transactions")

router = APIRouter()


# ─────────────────────────────────────────────
# POST /api/v1/transactions
# Initiate a new UPI transaction.
# ─────────────────────────────────────────────
@router.post(
    "/",
    response_model=CreateTransactionResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Initiate a UPI transaction",
    description=(
        "Accepts a transaction request, writes an INITIATED row to Postgres, "
        "publishes to Kafka, and returns immediately. "
        "Processing (INITIATED → PENDING) happens asynchronously via the Kafka consumer. "
        "Submitting the same txn_ref_id twice is safe — idempotent."
    ),
)
async def create_transaction(
    body: CreateTransactionRequest,
    session: AsyncSession = Depends(get_session),
) -> CreateTransactionResponse:
    now = datetime.now(timezone.utc)

    # ── Idempotent insert ──────────────────────────────────────────────
    # ON CONFLICT (txn_ref_id) DO NOTHING means duplicate POSTs are safe.
    # If this txn_ref_id already exists the insert is a no-op; we still
    # return 202 so the caller knows we have it.
    stmt = (
        pg_insert(Transaction)
        .values(
            id=uuid.uuid4(),
            txn_ref_id=body.txn_ref_id,
            payer_vpa=body.payer_vpa,
            payee_vpa=body.payee_vpa,
            amount=body.amount,
            currency=body.currency,
            state="INITIATED",
            initiated_at=now,
            updated_at=now,
            metadata_=body.metadata,
        )
        .on_conflict_do_nothing(index_elements=["txn_ref_id"])
    )
    await session.execute(stmt)

    # ── Audit log ─────────────────────────────────────────────────────
    # Write TXN_CREATED regardless of whether the insert was new or a
    # duplicate — the audit trail must be complete.
    audit = AuditLog(
        entity_type="transaction",
        entity_id=body.txn_ref_id,
        action="TXN_CREATED",
        old_value=None,
        new_value={
            "state": "INITIATED",
            "payer_vpa": body.payer_vpa,
            "payee_vpa": body.payee_vpa,
            "amount": str(body.amount),
            "currency": body.currency,
        },
        actor="payment-engine.api",
        timestamp=now,
    )
    session.add(audit)
    # session.commit() is called by get_session dependency on success

    # ── Publish to Kafka ───────────────────────────────────────────────
    # Publish AFTER the DB write succeeds. If Kafka is down, the row
    # is still in Postgres and can be re-published by a recovery job.
    # Never publish before writing to DB — you can't un-publish a message.
    try:
        publish_transaction_initiated(
            txn_ref_id=body.txn_ref_id,
            payer_vpa=body.payer_vpa,
            payee_vpa=body.payee_vpa,
            amount=str(body.amount),
            currency=body.currency,
            metadata=body.metadata,
        )
    except Exception as e:
        # Log and continue — the transaction is persisted in Postgres.
        # A background reconciliation job will re-publish stuck INITIATED rows.
        logger.error(
            "Kafka publish failed for %s — transaction persisted, will retry. Error: %s",
            body.txn_ref_id, e,
        )

    logger.info(
        "Transaction accepted | ref=%s | %s → %s | amount=%s %s",
        body.txn_ref_id, body.payer_vpa, body.payee_vpa, body.amount, body.currency,
    )

    return CreateTransactionResponse(txn_ref_id=body.txn_ref_id)


# ─────────────────────────────────────────────
# GET /api/v1/transactions/{txn_ref_id}
# Fetch a single transaction by reference ID.
# ─────────────────────────────────────────────
@router.get(
    "/{txn_ref_id}",
    response_model=TransactionResponse,
    summary="Get transaction by reference ID",
)
async def get_transaction(
    txn_ref_id: str,
    session: AsyncSession = Depends(get_session),
) -> TransactionResponse:
    result = await session.execute(
        select(Transaction).where(Transaction.txn_ref_id == txn_ref_id)
    )
    txn = result.scalar_one_or_none()

    if txn is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Transaction '{txn_ref_id}' not found.",
        )

    return TransactionResponse(
        id=txn.id,
        txn_ref_id=txn.txn_ref_id,
        upi_txn_id=txn.upi_txn_id,
        payer_vpa=txn.payer_vpa,
        payee_vpa=txn.payee_vpa,
        amount=txn.amount,
        currency=txn.currency,
        state=txn.state,
        initiated_at=txn.initiated_at,
        updated_at=txn.updated_at,
        settled_at=txn.settled_at,
        npci_rrn=txn.npci_rrn,
        iso_message_id=txn.iso_message_id,
        metadata=txn.metadata_ or {},
    )


# ─────────────────────────────────────────────
# GET /api/v1/transactions
# Paginated list with optional state filter.
# ─────────────────────────────────────────────
@router.get(
    "/",
    response_model=list[TransactionResponse],
    summary="List transactions",
)
async def list_transactions(
    state: str | None = Query(
        default=None,
        description=f"Filter by state. One of: {', '.join(sorted(VALID_STATES))}",
    ),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    session: AsyncSession = Depends(get_session),
) -> list[TransactionResponse]:

    if state and state not in VALID_STATES:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid state '{state}'. Must be one of: {sorted(VALID_STATES)}",
        )

    stmt = select(Transaction).order_by(Transaction.initiated_at.desc()).limit(limit).offset(offset)

    if state:
        stmt = stmt.where(Transaction.state == state)

    result = await session.execute(stmt)
    txns = result.scalars().all()

    return [
        TransactionResponse(
            id=t.id,
            txn_ref_id=t.txn_ref_id,
            upi_txn_id=t.upi_txn_id,
            payer_vpa=t.payer_vpa,
            payee_vpa=t.payee_vpa,
            amount=t.amount,
            currency=t.currency,
            state=t.state,
            initiated_at=t.initiated_at,
            updated_at=t.updated_at,
            settled_at=t.settled_at,
            npci_rrn=t.npci_rrn,
            iso_message_id=t.iso_message_id,
            metadata=t.metadata_ or {},
        )
        for t in txns
    ]