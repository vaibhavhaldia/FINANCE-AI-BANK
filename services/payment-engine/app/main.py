"""
FinAI Bank — Payment Engine
Module A: UPI Transaction Processing

Wires together:
  - Postgres (via db.py)
  - Kafka producer (via producers/transaction.py)
  - Kafka consumer loop (via consumers/transaction.py)
  - FastAPI routers (api/transactions.py)
  - Prometheus metrics (/metrics)
  - Health check (/health)
"""

import asyncio
import logging

from confluent_kafka.admin import AdminClient
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator
from sqlalchemy import text

from app.config import settings
from app.consumers.transaction import consume_loop, stop_consumer
from app.db import AsyncSessionLocal, close_db
from app.producers.transaction import flush_producer, init_producer

# ─────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("payment-engine")


# ─────────────────────────────────────────────
# Lifespan — startup + shutdown
# ─────────────────────────────────────────────
from contextlib import asynccontextmanager
from typing import AsyncGenerator

_consumer_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    global _consumer_task

    logger.info("🚀  Payment Engine starting | env=%s", settings.app_env)

    # ── 1. Verify Postgres ────────────────────────────────────────────
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        logger.info("✅  Postgres connected")
    except Exception as e:
        logger.critical("❌  Postgres connection failed: %s", e)
        raise

    # ── 2. Init Kafka producer ────────────────────────────────────────
    try:
        init_producer()
        logger.info("✅  Kafka producer ready")
    except Exception as e:
        logger.critical("❌  Kafka producer init failed: %s", e)
        raise

    # ── 3. Start Kafka consumer as background asyncio task ────────────
    _consumer_task = asyncio.create_task(
        consume_loop(),
        name="kafka-consumer-upi-raw",
    )
    logger.info("✅  Kafka consumer started | topic=%s", settings.kafka_topic_raw)

    yield  # ← application is live and serving requests

    # ── Shutdown ──────────────────────────────────────────────────────
    logger.info("🛑  Shutting down Payment Engine...")

    # Signal consumer to stop and wait for it to finish current message
    stop_consumer()
    if _consumer_task and not _consumer_task.done():
        try:
            await asyncio.wait_for(_consumer_task, timeout=15.0)
        except asyncio.TimeoutError:
            logger.warning("Consumer did not stop in 15s — cancelling task")
            _consumer_task.cancel()

    # Flush any in-flight Kafka messages
    flush_producer(timeout=10.0)

    # Close DB connection pool
    await close_db()

    logger.info("✅  Payment Engine shut down cleanly")


# ─────────────────────────────────────────────
# FastAPI app
# ─────────────────────────────────────────────
app = FastAPI(
    title="FinAI Bank — Payment Engine",
    description=(
        "UPI real-time payment processing. "
        "ISO 20022 parsing, five-state machine (INITIATED → PENDING → DEEMED → SETTLED → REVERSED), "
        "idempotent Postgres writes, Kafka event streaming."
    ),
    version="0.1.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# Auto-expose /metrics endpoint for Prometheus scraping
Instrumentator().instrument(app).expose(app)

# ─────────────────────────────────────────────
# Routers
# ─────────────────────────────────────────────
from app.api.transactions import router as txn_router

app.include_router(
    txn_router,
    prefix="/api/v1/transactions",
    tags=["transactions"],
)


# ─────────────────────────────────────────────
# Health check
# ─────────────────────────────────────────────
@app.get("/health", tags=["ops"])
async def health() -> JSONResponse:
    """
    Liveness + readiness probe.
    Returns 200 only when Postgres AND Kafka are reachable.
    Returns 503 if either dependency is down.
    Docker, Kubernetes, and load balancers call this endpoint.
    """
    checks: dict = {
        "service": "payment-engine",
        "version": "0.1.0",
        "env": settings.app_env,
        "postgres": False,
        "kafka": False,
        "consumer_running": _consumer_task is not None and not _consumer_task.done(),
    }
    healthy = True

    # Postgres check
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        checks["postgres"] = True
    except Exception as e:
        logger.warning("Health: Postgres check failed: %s", e)
        healthy = False

    # Kafka check — metadata call via admin client
    try:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
        meta = admin.list_topics(timeout=3)
        checks["kafka"] = True
        checks["kafka_topics"] = len(meta.topics)
    except Exception as e:
        logger.warning("Health: Kafka check failed: %s", e)
        healthy = False

    checks["status"] = "ok" if healthy else "degraded"
    return JSONResponse(content=checks, status_code=200 if healthy else 503)