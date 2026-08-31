"""
Kafka producer — publishes ALERT_RAISED events to finai.alerts.
"""

import json
import logging
from datetime import datetime, timezone

from confluent_kafka import Producer

from app.config import settings

logger = logging.getLogger("crime-engine.producer")

_producer: Producer | None = None


def init_producer() -> None:
    global _producer
    _producer = Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "snappy",
        "retries": 5,
    })
    logger.info("Alert producer initialised | brokers=%s", settings.kafka_bootstrap_servers)


def flush_producer(timeout: float = 10.0) -> None:
    if _producer:
        _producer.flush(timeout=timeout)


def publish_alert(
    txn_ref_id: str,
    alert_type: str,
    risk_score: float,
    shap_values: list[dict],
) -> None:
    if _producer is None:
        raise RuntimeError("Producer not initialised — call init_producer() first")

    payload = json.dumps({
        "event_type":   "ALERT_RAISED",
        "txn_ref_id":   txn_ref_id,
        "alert_type":   alert_type,
        "risk_score":   risk_score,
        "shap_values":  shap_values,
        "timestamp":    datetime.now(timezone.utc).isoformat(),
    }).encode("utf-8")

    _producer.produce(
        topic=settings.kafka_topic_alerts,
        key=txn_ref_id.encode("utf-8"),
        value=payload,
        callback=lambda err, msg: (
            logger.error("Alert publish failed | ref=%s | %s", txn_ref_id, err)
            if err else
            logger.debug("Alert published | ref=%s | topic=%s", txn_ref_id, msg.topic())
        ),
    )
    _producer.poll(0)
