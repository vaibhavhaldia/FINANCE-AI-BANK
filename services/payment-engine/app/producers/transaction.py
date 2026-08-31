"""
Kafka producer — payment-engine

Thin wrapper around the confluent-kafka Producer singleton.
The producer is initialised once at startup (in lifespan) and
injected here. All publish calls go through this module so
serialisation, error handling, and topic routing stay in one place.
"""

import json
import logging
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import KafkaException, Producer

from app.config import settings
from app.schemas.transaction import StateTransitionEvent, TransactionEvent

logger = logging.getLogger("payment-engine.producer")

# ─────────────────────────────────────────────
# Module-level producer singleton.
# Initialised by init_producer() in lifespan startup.
# Never instantiate Producer directly in handlers.
# ─────────────────────────────────────────────
_producer: Producer | None = None


def init_producer() -> Producer:
    """
    Create and store the global producer instance.
    Call once at application startup.
    """
    global _producer
    _producer = Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "acks": "all",               # leader + all in-sync replicas must ack
        "retries": 5,
        "retry.backoff.ms": 300,
        "enable.idempotence": True,  # exactly-once producer semantics
        "compression.type": "snappy",
        "linger.ms": 5,              # batch messages within 5ms window
    })
    logger.info("Kafka producer initialised | brokers=%s", settings.kafka_bootstrap_servers)
    return _producer


def get_producer() -> Producer:
    """Return the global producer. Raises if not initialised."""
    if _producer is None:
        raise RuntimeError("Kafka producer not initialised. Call init_producer() at startup.")
    return _producer


def flush_producer(timeout: float = 10.0) -> None:
    """Flush in-flight messages. Call at shutdown."""
    if _producer is not None:
        remaining = _producer.flush(timeout=timeout)
        if remaining > 0:
            logger.warning("Kafka flush timed out — %d messages undelivered", remaining)
        else:
            logger.info("Kafka producer flushed cleanly")


# ─────────────────────────────────────────────
# Delivery callback — called by confluent-kafka
# after each message is acked or failed.
# ─────────────────────────────────────────────
def _delivery_report(err: Any, msg: Any) -> None:
    if err:
        logger.error(
            "Kafka delivery FAILED | topic=%s | key=%s | error=%s",
            msg.topic(), msg.key(), err,
        )
    else:
        logger.debug(
            "Kafka delivered | topic=%s | partition=%d | offset=%d | key=%s",
            msg.topic(), msg.partition(), msg.offset(), msg.key(),
        )


# ─────────────────────────────────────────────
# Internal publish helper
# ─────────────────────────────────────────────
def _publish(topic: str, key: str, payload: dict[str, Any]) -> None:
    """
    Serialise payload to JSON and produce to topic.
    Uses txn_ref_id as the message key — Kafka guarantees
    ordering within a partition, and same key = same partition,
    so all events for one transaction arrive in order.
    """
    producer = get_producer()
    try:
        producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=json.dumps(payload, default=str).encode("utf-8"),
            on_delivery=_delivery_report,
        )
        # poll(0) triggers delivery callbacks without blocking
        producer.poll(0)
    except KafkaException as e:
        logger.error("Kafka produce failed | topic=%s | key=%s | error=%s", topic, key, e)
        raise


# ─────────────────────────────────────────────
# Public publish functions
# ─────────────────────────────────────────────
def publish_transaction_initiated(
    txn_ref_id: str,
    payer_vpa: str,
    payee_vpa: str,
    amount: str,
    currency: str,
    metadata: dict[str, Any] | None = None,
) -> None:
    """
    Publishes to upi.transactions.raw.
    Called by the POST /transactions endpoint immediately after
    writing the INITIATED row to Postgres.
    """
    event = TransactionEvent(
        txn_ref_id=txn_ref_id,
        payer_vpa=payer_vpa,
        payee_vpa=payee_vpa,
        amount=amount,
        currency=currency,
        initiated_at=datetime.now(timezone.utc).isoformat(),
        metadata=metadata or {},
    )
    _publish(
        topic=settings.kafka_topic_raw,
        key=txn_ref_id,
        payload=event.model_dump(),
    )
    logger.info("Published TRANSACTION_INITIATED | ref=%s | topic=%s", txn_ref_id, settings.kafka_topic_raw)


def publish_state_changed(
    txn_ref_id: str,
    previous_state: str,
    new_state: str,
    actor: str = "payment-engine",
) -> None:
    """
    Publishes to upi.transactions.processed after every state transition.
    Downstream consumers (crime-engine, kyc-service) subscribe to this topic.
    """
    event = StateTransitionEvent(
        txn_ref_id=txn_ref_id,
        previous_state=previous_state,
        new_state=new_state,
        actor=actor,
        timestamp=datetime.now(timezone.utc).isoformat(),
    )
    _publish(
        topic=settings.kafka_topic_processed,
        key=txn_ref_id,
        payload=event.model_dump(),
    )
    logger.info(
        "Published STATE_CHANGED | ref=%s | %s → %s | topic=%s",
        txn_ref_id, previous_state, new_state, settings.kafka_topic_processed,
    )


def publish_deemed_candidate(txn_ref_id: str) -> None:
    """
    Publishes to upi.transactions.deemed.
    Called by the reconciliation job when a PENDING transaction
    exceeds T+30min without an NPCI settlement response.
    """
    payload = {
        "event_version": "1.0",
        "event_type": "DEEMED_CANDIDATE",
        "txn_ref_id": txn_ref_id,
        "flagged_at": datetime.now(timezone.utc).isoformat(),
    }
    _publish(
        topic=settings.kafka_topic_deemed,
        key=txn_ref_id,
        payload=payload,
    )
    logger.info("Published DEEMED_CANDIDATE | ref=%s", txn_ref_id)