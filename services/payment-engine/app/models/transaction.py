"""
SQLAlchemy ORM models — payment-engine
Mirrors infra/postgres/init.sql exactly.
Two tables owned by this service: transactions + audit_log.
"""

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Numeric,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, relationship


class Base(DeclarativeBase):
    pass


# ─────────────────────────────────────────────
# TRANSACTIONS
# ─────────────────────────────────────────────
class Transaction(Base):
    __tablename__ = "transactions"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    txn_ref_id = Column(String(50), unique=True, nullable=False, index=True)
    upi_txn_id = Column(String(50), nullable=True)
    payer_vpa = Column(String(100), nullable=False)
    payee_vpa = Column(String(100), nullable=False)
    amount = Column(Numeric(15, 2), nullable=False)
    currency = Column(String(3), nullable=False, default="INR")
    state = Column(String(20), nullable=False, default="INITIATED")
    initiated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now())
    settled_at = Column(DateTime(timezone=True), nullable=True)
    npci_rrn = Column(String(50), nullable=True)
    iso_message_id = Column(String(50), nullable=True)
    metadata_ = Column("metadata", JSONB, nullable=False, default=dict)

    # Relationship — all audit events for this transaction
    audit_entries = relationship(
        "AuditLog",
        foreign_keys="AuditLog.entity_id",
        primaryjoin="Transaction.txn_ref_id == AuditLog.entity_id",
        lazy="noload",   # never auto-load; fetch explicitly when needed
    )

    __table_args__ = (
        Index("idx_txn_state", "state"),
        Index("idx_txn_payer_vpa", "payer_vpa", "initiated_at"),
        Index("idx_txn_payee_vpa", "payee_vpa", "initiated_at"),
    )

    def __repr__(self) -> str:
        return f"<Transaction ref={self.txn_ref_id} state={self.state} amount={self.amount}>"


# ─────────────────────────────────────────────
# AUDIT LOG — append-only, never update rows
# ─────────────────────────────────────────────
class AuditLog(Base):
    __tablename__ = "audit_log"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    entity_type = Column(String(50), nullable=False)   # "transaction" | "alert" | "kyc_profile"
    entity_id = Column(String(50), nullable=False)     # txn_ref_id or UUID string
    action = Column(String(80), nullable=False)        # "TXN_STATE_CHANGE" | "TXN_CREATED" etc.
    old_value = Column(JSONB, nullable=True)
    new_value = Column(JSONB, nullable=True)
    actor = Column(String(100), nullable=True)         # "payment-engine" | "crime-engine"
    correlation_id = Column(String(50), nullable=True) # Kafka offset or request ID
    timestamp = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    __table_args__ = (
        Index("idx_audit_entity", "entity_type", "entity_id", "timestamp"),
        Index("idx_audit_timestamp", "timestamp"),
    )

    def __repr__(self) -> str:
        return f"<AuditLog entity={self.entity_type}/{self.entity_id} action={self.action}>"