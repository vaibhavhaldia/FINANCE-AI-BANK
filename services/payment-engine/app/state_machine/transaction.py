"""
UPI Transaction State Machine — payment-engine

State diagram:
                    ┌─────────────┐
                    │  INITIATED  │
                    └──────┬──────┘
                           │ Kafka consumer picks up
                           ▼
                    ┌─────────────┐
              ┌────►│   PENDING   │◄────────────────────┐
              │     └──────┬──────┘                     │
              │            │                            │
              │     ┌──────┴──────┐                     │
              │     ▼             ▼                     │
              │  DEEMED        SETTLED (terminal)       │
              │  (T+30min      (NPCI confirmed)         │
              │  no response)                           │
              │     │                                   │
              │     ▼                                   │
              │  SETTLED (terminal)                     │
              │                                         │
              └──── REVERSED (terminal) ────────────────┘
                   (any non-terminal state)

Rules:
- SETTLED and REVERSED are terminal — no exit.
- Every transition writes to audit_log in the same DB transaction.
- Invalid transitions raise InvalidTransitionError (never silently ignored).
"""

import logging
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.transaction import AuditLog, Transaction

logger = logging.getLogger("payment-engine.state_machine")

# ─────────────────────────────────────────────
# Transition table — the single source of truth.
# Key   = current state
# Value = set of states this can legally move to
# ─────────────────────────────────────────────
VALID_TRANSITIONS: dict[str, list[str]] = {
    "INITIATED": ["PENDING", "REVERSED"],
    "PENDING":   ["DEEMED", "SETTLED", "REVERSED"],
    "DEEMED":    ["SETTLED", "REVERSED"],
    "SETTLED":   [],          # terminal
    "REVERSED":  [],          # terminal
}

TERMINAL_STATES = {"SETTLED", "REVERSED"}


# ─────────────────────────────────────────────
# Custom exceptions
# ─────────────────────────────────────────────
class InvalidTransitionError(Exception):
    """Raised when a state transition is not permitted by the table."""

    def __init__(self, txn_ref_id: str, from_state: str, to_state: str):
        self.txn_ref_id = txn_ref_id
        self.from_state = from_state
        self.to_state = to_state
        super().__init__(
            f"Invalid transition for {txn_ref_id}: {from_state} → {to_state}. "
            f"Allowed: {VALID_TRANSITIONS.get(from_state, [])}"
        )


class TransactionNotFoundError(Exception):
    """Raised when txn_ref_id does not exist in the DB."""

    def __init__(self, txn_ref_id: str):
        self.txn_ref_id = txn_ref_id
        super().__init__(f"Transaction not found: {txn_ref_id}")


class TerminalStateError(Exception):
    """Raised when attempting to transition out of a terminal state."""

    def __init__(self, txn_ref_id: str, state: str):
        super().__init__(
            f"Transaction {txn_ref_id} is in terminal state '{state}' — no further transitions allowed."
        )


# ─────────────────────────────────────────────
# Pure validation — no DB, no side effects
# ─────────────────────────────────────────────
def can_transition(from_state: str, to_state: str) -> bool:
    """Returns True if the transition is permitted, False otherwise."""
    return to_state in VALID_TRANSITIONS.get(from_state, [])


def assert_transition(txn_ref_id: str, from_state: str, to_state: str) -> None:
    """
    Raises the appropriate exception if the transition is invalid.
    Call this before touching the DB.
    """
    if from_state in TERMINAL_STATES:
        raise TerminalStateError(txn_ref_id, from_state)
    if not can_transition(from_state, to_state):
        raise InvalidTransitionError(txn_ref_id, from_state, to_state)


# ─────────────────────────────────────────────
# Core — apply a state transition with full audit trail
# ─────────────────────────────────────────────
async def apply_transition(
    session: AsyncSession,
    txn_ref_id: str,
    to_state: str,
    actor: str = "payment-engine",
    correlation_id: str | None = None,
    extra_fields: dict[str, Any] | None = None,
) -> Transaction:
    """
    Applies a state transition atomically:
      1. Fetch the transaction (raises TransactionNotFoundError if missing)
      2. Validate the transition (raises InvalidTransitionError / TerminalStateError)
      3. UPDATE transactions SET state = to_state  ┐ same DB transaction
      4. INSERT into audit_log                      ┘
      5. Return the updated Transaction object

    The caller owns the session transaction — they call commit() or rollback().
    This function never commits.

    Usage:
        async with AsyncSessionLocal() as session:
            txn = await apply_transition(session, "TXN-001", "PENDING")
            await session.commit()
    """
    # 1. Fetch current state
    result = await session.get(Transaction, txn_ref_id, with_for_update=True)
    # Note: .get() uses primary key — txn_ref_id is not PK, so use scalar below.

    from sqlalchemy import select
    stmt = select(Transaction).where(Transaction.txn_ref_id == txn_ref_id).with_for_update()
    row = await session.execute(stmt)
    txn = row.scalar_one_or_none()

    if txn is None:
        raise TransactionNotFoundError(txn_ref_id)

    from_state = txn.state

    # 2. Validate
    assert_transition(txn_ref_id, from_state, to_state)

    # 3. Update transaction state
    now = datetime.now(timezone.utc)
    txn.state = to_state
    txn.updated_at = now

    # Set settled_at timestamp when reaching terminal SETTLED state
    if to_state == "SETTLED":
        txn.settled_at = now

    # Apply any extra field updates (e.g. npci_rrn arriving from settlement file)
    if extra_fields:
        for field, value in extra_fields.items():
            if hasattr(txn, field):
                setattr(txn, field, value)

    session.add(txn)

    # 4. Write audit log row (append-only)
    audit = AuditLog(
        entity_type="transaction",
        entity_id=txn_ref_id,
        action="TXN_STATE_CHANGE",
        old_value={"state": from_state},
        new_value={"state": to_state},
        actor=actor,
        correlation_id=correlation_id,
        timestamp=now,
    )
    session.add(audit)

    logger.info(
        "State transition | ref=%s | %s → %s | actor=%s",
        txn_ref_id, from_state, to_state, actor,
    )

    return txn


# ─────────────────────────────────────────────
# Helper — write audit row for non-state events
# (e.g. TXN_CREATED, DEEMED_RECONCILED)
# ─────────────────────────────────────────────
async def write_audit(
    session: AsyncSession,
    entity_type: str,
    entity_id: str,
    action: str,
    new_value: dict[str, Any],
    old_value: dict[str, Any] | None = None,
    actor: str = "payment-engine",
    correlation_id: str | None = None,
) -> None:
    """Append a non-transition audit event. Caller must commit."""
    audit = AuditLog(
        entity_type=entity_type,
        entity_id=entity_id,
        action=action,
        old_value=old_value,
        new_value=new_value,
        actor=actor,
        correlation_id=correlation_id,
        timestamp=datetime.now(timezone.utc),
    )
    session.add(audit)