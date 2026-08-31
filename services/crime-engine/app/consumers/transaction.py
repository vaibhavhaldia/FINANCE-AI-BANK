"""
Kafka consumer — upi.transactions.processed
Scores PENDING transactions by fetching full details from Postgres.
"""

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException
from sqlalchemy import select, text

from app.config import settings
from app.db import AsyncSessionLocal
from app.models.alert import Alert
from app.producers.alert import publish_alert
from app.scoring.drift import PSIDetector
from app.scoring.features import extract
from app.scoring.model import FraudScorer
from app.scoring.shap_explainer import ShapExplainer

logger = logging.getLogger("crime-engine.consumer")

_running = False
_scorer: FraudScorer | None = None
_explainer: ShapExplainer | None = None
_drift: PSIDetector | None = None


def _make_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers":     settings.kafka_bootstrap_servers,
        "group.id":              settings.kafka_consumer_group,
        "auto.offset.reset":     "earliest",
        "enable.auto.commit":    False,
        "session.timeout.ms":    30000,
        "heartbeat.interval.ms": 10000,
    })


async def _fetch_txn(txn_ref_id: str) -> dict | None:
    """Fetch full transaction row from Postgres."""
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            text(
                "SELECT txn_ref_id, payer_vpa, payee_vpa, amount, currency, "
                "initiated_at FROM transactions WHERE txn_ref_id = :ref"
            ),
            {"ref": txn_ref_id},
        )
        row = result.mappings().one_or_none()
        if row is None:
            return None
        return dict(row)


async def _handle_message(payload: dict) -> None:
    event_type = payload.get("event_type", "")
    if event_type != "STATE_CHANGED":
        logger.debug("Skipping event_type=%s", event_type)
        return

    new_state = payload.get("new_state", "")
    if new_state != "PENDING":
        logger.debug("Skipping new_state=%s", new_state)
        return

    txn_ref_id = payload.get("txn_ref_id")
    if not txn_ref_id:
        logger.warning("Missing txn_ref_id — skipping")
        return

    # Fetch full transaction details from Postgres
    txn = await _fetch_txn(txn_ref_id)
    if txn is None:
        logger.error("Transaction not found in DB | ref=%s", txn_ref_id)
        return

    # Merge DB fields into payload for feature extraction
    scoring_payload = {
        **payload,
        "txn_ref_id":   txn["txn_ref_id"],
        "payer_vpa":    txn["payer_vpa"],
        "payee_vpa":    txn["payee_vpa"],
        "amount":       float(txn["amount"]),
        "currency":     txn["currency"],
        "initiated_at": txn["initiated_at"],
    }

    # 1. Feature extraction
    features = extract(scoring_payload)

    # 2. Score
    risk_score = _scorer.predict(features)

    # 3. SHAP
    shap_top3 = _explainer.top_contributors(features)

    # 4. PSI
    _drift.observe(features)

    logger.info(
        "Scored | ref=%s | amount=%.2f | risk=%.4f | top=%s(%.4f)",
        txn_ref_id,
        float(txn["amount"]),
        risk_score,
        shap_top3[0]["feature"] if shap_top3 else "n/a",
        shap_top3[0]["shap_value"] if shap_top3 else 0,
    )

    if risk_score >= settings.review_threshold:
        alert_type = "HIGH_RISK" if risk_score >= settings.alert_threshold else "MEDIUM_RISK"

        async with AsyncSessionLocal() as session:
            try:
                alert = Alert(
                    id=uuid.uuid4(),
                    txn_ref_id=txn_ref_id,
                    alert_type=alert_type,
                    risk_score=risk_score,
                    shap_values={"top_contributors": shap_top3},
                )
                session.add(alert)
                await session.commit()
                logger.info(
                    "Alert persisted | ref=%s | type=%s | score=%.4f",
                    txn_ref_id, alert_type, risk_score,
                )
            except Exception as e:
                await session.rollback()
                logger.error("Alert persist failed | ref=%s | %s", txn_ref_id, e)
                raise

        publish_alert(
            txn_ref_id=txn_ref_id,
            alert_type=alert_type,
            risk_score=risk_score,
            shap_values=shap_top3,
        )


async def consume_loop() -> None:
    global _running, _scorer, _explainer, _drift
    _running = True

    loop = asyncio.get_event_loop()

    logger.info("Initialising fraud scorer...")
    _scorer = await loop.run_in_executor(None, FraudScorer)
    _explainer = ShapExplainer(_scorer._booster)

    _drift = PSIDetector()
    import numpy as np
    rng = np.random.default_rng(42)
    _drift.set_baseline(rng.random((500, 12)).astype("float32"))

    consumer = _make_consumer()
    consumer.subscribe([settings.kafka_topic_processed])
    logger.info(
        "Consumer started | group=%s | topic=%s",
        settings.kafka_consumer_group, settings.kafka_topic_processed,
    )

    try:
        while _running:
            msg = await loop.run_in_executor(None, lambda: consumer.poll(timeout=1.0))
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            try:
                raw = msg.value()
                if raw is None:
                    consumer.commit(message=msg, asynchronous=False)
                    continue
                payload = json.loads(raw.decode("utf-8"))
                await _handle_message(payload)
                consumer.commit(message=msg, asynchronous=False)
            except json.JSONDecodeError as e:
                logger.error("Malformed JSON | offset=%d | %s", msg.offset(), e)
                consumer.commit(message=msg, asynchronous=False)
            except Exception as e:
                logger.error("Processing failed | offset=%d | %s", msg.offset(), e)
                await asyncio.sleep(1)

    except asyncio.CancelledError:
        logger.info("Consumer cancelled")
    finally:
        consumer.close()
        logger.info("Consumer closed")


def stop_consumer() -> None:
    global _running
    _running = False
