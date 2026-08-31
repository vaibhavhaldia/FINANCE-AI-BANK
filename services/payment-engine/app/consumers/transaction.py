"""
Kafka consumer — upi.transactions.raw
payment-engine

Consumes TRANSACTION_INITIATED events and drives the state machine:
  INITIATED → PENDING

Flow per message:
  1. Deserialise JSON
  2. Write Transaction row to Postgres (idempotent — ON CONFLICT DO NOTHING)
  3. Apply state transition INITIATED → PENDING via state machine
  4. Publish STATE_CHANGED to upi.transactions.processed
  5. Commit Kafka offset  ← only after all of the above succeed

Offset is committed MANUALLY and ONLY after a successful Postgres write.
If anything fails, the offset is NOT committed — Kafka redelivers the
message on the next poll. Idempotency in the DB means redelivery is safe.
"""

import asyncio
import json
import logging
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException

from app.config import settings
from app.db import AsyncSessionLocal
from app.models.transaction import AuditLog, Transaction
from app.producers.transaction import publish_state_changed
from app.state_machine.transitions import (
    InvalidTransitionError,
    TerminalStateError,
    TransactionNotFoundError,
    apply_transition,
    write_audit,
)

logger = logging.getLogger("payment-engine.consumer")

# Stop signal — set to True by lifespan shutdown to break the poll loop
_running = False


# ─────────────────────────────────────────────
# Consumer factory
# ─────────────────────────────────────────────
def _make_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.kafka_consumer_group,
        "auto.offset.reset": "earliest",       # start from beginning if no committed offset
        "enable.auto.commit": False,            # CRITICAL: manual commit only
        "session.timeout.ms": 30000,
        "heartbeat.interval.ms": 10000,
        "max.poll.interval.ms": 300000,         # 5 min max between polls
    })


# ─────────────────────────────────────────────
# Message handler — runs per message inside the poll loop
# ─────────────────────────────────────────────
async def _handle_message(payload: dict) -> None:
    """
    Process a single TRANSACTION_INITIATED event.
    Raises on unrecoverable errors so the caller skips the offset commit.
    """
    txn_ref_id = payload.get("txn_ref_id")
    if not txn_ref_id:
        logger.warning("Skipping malformed message — missing txn_ref_id: %s", payload)
        return

    event_type = payload.get("event_type", "")
    if event_type != "TRANSACTION_INITIATED":
        logger.debug("Skipping event_type=%s for ref=%s", event_type, txn_ref_id)
        return

    async with AsyncSessionLocal() as session:
        try:
            # ── Step 1: Ensure Transaction row exists (idempotent) ────────
            # The API already wrote this row, but the consumer must be safe
            # to run even if the row doesn't exist yet (rare race condition).
            from sqlalchemy import select
            from sqlalchemy.dialects.postgresql import insert as pg_insert

            existing = await session.execute(
                select(Transaction).where(Transaction.txn_ref_id == txn_ref_id)
            )
            txn = existing.scalar_one_or_none()

            if txn is None:
                # Consumer received the event before the API committed — insert it
                import uuid
                now = datetime.now(timezone.utc)
                stmt = (
                    pg_insert(Transaction)
                    .values(
                        id=uuid.uuid4(),
                        txn_ref_id=txn_ref_id,
                        payer_vpa=payload.get("payer_vpa", ""),
                        payee_vpa=payload.get("payee_vpa", ""),
                        amount=payload.get("amount", "0"),
                        currency=payload.get("currency", "INR"),
                        state="INITIATED",
                        initiated_at=now,
                        updated_at=now,
                        metadata_=payload.get("metadata", {}),
                    )
                    .on_conflict_do_nothing(index_elements=["txn_ref_id"])
                )
                await session.execute(stmt)
                await session.commit()
                logger.info("Consumer created missing Transaction row | ref=%s", txn_ref_id)

            # ── Step 2: Apply INITIATED → PENDING transition ──────────────
            txn = await apply_transition(
                session=session,
                txn_ref_id=txn_ref_id,
                to_state="PENDING",
                actor="payment-engine.consumer",
                correlation_id=payload.get("event_version"),
            )
            await session.commit()

            logger.info("Processed | ref=%s | INITIATED → PENDING", txn_ref_id)

            # ── Step 3: Publish state change downstream ───────────────────
            # Publish AFTER commit — downstream consumers should only see
            # state changes that are durably written in Postgres.
            publish_state_changed(
                txn_ref_id=txn_ref_id,
                previous_state="INITIATED",
                new_state="PENDING",
            )

        except InvalidTransitionError as e:
            # Already in PENDING or beyond — this is a redelivered message.
            # Safe to ignore: the transition already happened.
            logger.info(
                "Skipping duplicate delivery | ref=%s | %s → PENDING already done",
                txn_ref_id, e.from_state,
            )
            await session.rollback()

        except TerminalStateError as e:
            # Transaction is SETTLED or REVERSED — dead-letter this message.
            logger.warning(
                "Terminal state — dead-lettering | ref=%s | %s", txn_ref_id, e,
            )
            await session.rollback()
            # TODO Phase 5: publish to dead-letter topic for ops visibility

        except TransactionNotFoundError:
            # Should not happen after the idempotent insert above.
            logger.error("Transaction still not found after insert | ref=%s", txn_ref_id)
            await session.rollback()
            raise   # re-raise so offset is NOT committed → Kafka redelivers

        except Exception as e:
            logger.error("Unhandled error processing ref=%s: %s", txn_ref_id, e, exc_info=True)
            await session.rollback()
            raise   # re-raise so offset is NOT committed → Kafka redelivers


# ─────────────────────────────────────────────
# Consumer loop — runs as asyncio background task
# ─────────────────────────────────────────────
# async def consume_loop() -> None:
    """
    Long-running background coroutine.
    Started in FastAPI lifespan, stopped via _running flag on shutdown.

    The confluent-kafka Consumer is synchronous — poll() blocks.
    We run it in a thread executor so the async event loop stays free.
    """
async def _run_consumer() -> None:
    consumer = _make_consumer()
    consumer.subscribe([settings.kafka_topic_raw])
    logger.info(
        "Consumer started | group=%s | topic=%s",
        settings.kafka_consumer_group, settings.kafka_topic_raw,
    )
    loop = asyncio.get_event_loop()
    try:
        while True:
            from app.consumers.transaction import _running
            if not _running:
                break
            msg = await loop.run_in_executor(None, lambda: consumer.poll(timeout=1.0))
            # poll() in thread executor — non-blocking for the event loop
            # msg = await loop.run_in_executor(
            #     None,
            #     lambda: consumer.poll(timeout=1.0),   # 1s poll timeout
            # )

            if msg is None:
                continue   # no message in this poll window

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Reached end of partition — normal, keep polling
                    logger.debug("Partition EOF | %s [%d]", msg.topic(), msg.partition())
                    continue
                else:
                    logger.error("Kafka consumer error: %s", msg.error())
                    raise KafkaException(msg.error())

            # ── Process message ───────────────────────────────────────────
            try:
                raw = msg.value()
                if raw is None:
                    logger.warning("Received null message — skipping")
                    consumer.commit(message=msg, asynchronous=False)
                    continue

                payload = json.loads(raw.decode("utf-8"))
                logger.debug(
                    "Received | topic=%s | partition=%d | offset=%d | key=%s",
                    msg.topic(), msg.partition(), msg.offset(),
                    msg.key().decode("utf-8") if msg.key() else None,
                )

                await _handle_message(payload)

                # ── Commit offset ONLY after successful processing ────────
                # asynchronous=False blocks until the broker acks the commit.
                # Slower but safe — async commits can be lost if the consumer
                # crashes between produce and ack.
                consumer.commit(message=msg, asynchronous=False)

            except json.JSONDecodeError as e:
                logger.error("Malformed JSON in message | offset=%d | %s", msg.offset(), e)
                # Commit anyway — malformed messages can never be processed,
                # retrying them forever blocks the partition.
                consumer.commit(message=msg, asynchronous=False)

            except Exception as e:
                # _handle_message raised — do NOT commit. Kafka redelivers.
                logger.error(
                    "Message processing failed | offset=%d | will redeliver | %s",
                    msg.offset(), e,
                )
                # Brief back-off before next poll to avoid tight error loops
                await asyncio.sleep(1)

    except asyncio.CancelledError:
        logger.info("Consumer task cancelled — shutting down")
    finally:
        consumer.close()
        logger.info("Consumer closed cleanly")

async def consume_loop() -> None:
    global _running
    _running = True

    while _running:
        try:
            await _run_consumer()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("Consumer crashed (%s) — restarting in 5s", e)
            await asyncio.sleep(5)

def stop_consumer() -> None:
    """Signal the consume_loop to exit. Call in lifespan shutdown."""
    global _running
    _running = False
    logger.info("Consumer stop signal sent")