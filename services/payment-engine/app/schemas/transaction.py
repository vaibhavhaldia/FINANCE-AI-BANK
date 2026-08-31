"""
Pydantic schemas — payment-engine
Separates the API contract (what the client sends/receives)
from the ORM model (what's stored in Postgres).
Never expose ORM models directly in API responses.
"""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, Field, field_validator, model_validator


# ─────────────────────────────────────────────
# Valid states — single source of truth
# ─────────────────────────────────────────────
VALID_STATES = {"INITIATED", "PENDING", "DEEMED", "SETTLED", "REVERSED"}


# ─────────────────────────────────────────────
# REQUEST — what the caller POSTs
# ─────────────────────────────────────────────
class CreateTransactionRequest(BaseModel):
    """
    Inbound UPI transaction initiation.
    txn_ref_id is the caller's idempotency key — they generate it,
    we store it, and duplicate POSTs with the same key are safe.
    """

    txn_ref_id: str = Field(
        ...,
        min_length=8,
        max_length=50,
        description="Caller-generated idempotency key. Retrying with the same key is safe.",
        examples=["TXN-20240831-001"],
    )
    payer_vpa: str = Field(
        ...,
        min_length=3,
        max_length=100,
        description="Payer UPI Virtual Payment Address, e.g. user@oksbi",
        examples=["alice@oksbi"],
    )
    payee_vpa: str = Field(
        ...,
        min_length=3,
        max_length=100,
        description="Payee UPI Virtual Payment Address, e.g. merchant@ybl",
        examples=["merchant@ybl"],
    )
    amount: Decimal = Field(
        ...,
        gt=0,
        le=Decimal("200000"),        # RBI UPI per-transaction limit: ₹2 lakh
        decimal_places=2,
        description="Transaction amount in INR. Max ₹2,00,000 per RBI UPI limits.",
        examples=[1500.00],
    )
    currency: str = Field(default="INR", pattern=r"^[A-Z]{3}$")
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Optional key-value metadata (device info, channel, etc.)",
    )

    @field_validator("payer_vpa", "payee_vpa")
    @classmethod
    def validate_vpa_format(cls, v: str) -> str:
        """Basic VPA format check — must contain exactly one @."""
        if v.count("@") != 1:
            raise ValueError(f"Invalid VPA format: '{v}'. Must be in handle@provider format.")
        handle, provider = v.split("@")
        if not handle or not provider:
            raise ValueError(f"Invalid VPA: handle and provider cannot be empty.")
        return v.lower()

    @model_validator(mode="after")
    def payer_payee_different(self) -> "CreateTransactionRequest":
        """A VPA cannot pay itself."""
        if self.payer_vpa == self.payee_vpa:
            raise ValueError("payer_vpa and payee_vpa must be different.")
        return self


# ─────────────────────────────────────────────
# RESPONSE — what the API returns
# ─────────────────────────────────────────────
class TransactionResponse(BaseModel):
    """Full transaction state as returned by GET /transactions/{txn_ref_id}."""

    id: uuid.UUID
    txn_ref_id: str
    upi_txn_id: str | None
    payer_vpa: str
    payee_vpa: str
    amount: Decimal
    currency: str
    state: str
    initiated_at: datetime
    updated_at: datetime
    settled_at: datetime | None
    npci_rrn: str | None
    iso_message_id: str | None
    metadata: dict[str, Any]

    model_config = {"from_attributes": True}   # allows ORM → Pydantic conversion


class CreateTransactionResponse(BaseModel):
    """
    Returned immediately on POST — before Kafka consumer processes the message.
    State is INITIATED; the consumer will move it to PENDING asynchronously.
    """

    txn_ref_id: str
    state: str = "INITIATED"
    message: str = "Transaction accepted. Processing asynchronously via Kafka."


# ─────────────────────────────────────────────
# KAFKA EVENT — what gets published to upi.transactions.raw
# Internal schema; not exposed via API.
# ─────────────────────────────────────────────
class TransactionEvent(BaseModel):
    """
    Canonical Kafka message schema for upi.transactions.raw.
    Versioned with event_version so consumers can handle schema evolution.
    """

    event_version: str = "1.0"
    event_type: str = "TRANSACTION_INITIATED"
    txn_ref_id: str
    payer_vpa: str
    payee_vpa: str
    amount: str          # serialised as string to avoid float precision issues
    currency: str
    initiated_at: str    # ISO 8601
    metadata: dict[str, Any] = Field(default_factory=dict)


# ─────────────────────────────────────────────
# STATE TRANSITION EVENT — published to upi.transactions.processed
# ─────────────────────────────────────────────
class StateTransitionEvent(BaseModel):
    """Published after every successful state change."""

    event_version: str = "1.0"
    event_type: str = "STATE_CHANGED"
    txn_ref_id: str
    previous_state: str
    new_state: str
    actor: str = "payment-engine"
    timestamp: str       # ISO 8601