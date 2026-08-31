"""
FinAI Bank — Payment Engine
Module A: UPI Transaction Processing
"""

import logging
import time
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

# ─────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────
logging.basicConfig(
    level=getattr(logging, settings.log_level),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("payment-engine")

# ─────────────────────────────────────────────
# Database engine (async)
# ─────────────────────────────────────────────
engine = create_async_engine(
    settings.database_url,
    pool_size=10,
    max_overflow=20,
    pool_pre_ping=True,         # drop stale connections automatically
    echo=(settings.app_env == "development"),
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)

# ─────────────────────────────────────────────
# Kafka producer (module-level singleton)
# ─────────────────────────────────────────────
kafka_producer: Producer | None = None


def _delivery_report(err, msg):
    """Kafka delivery callback — logs failures."""
    if err:
        logger.error("Kafka delivery failed | topic=%s | error=%s", msg.topic(), err)
    else:
        logger.debug("Kafka delivered | topic=%s | partition=%d | offset=%d",
                     msg.topic(), msg.partition(), msg.offset())


# ─────────────────────────────────────────────
# Startup / Shutdown lifecycle
# ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    global kafka_producer

    logger.info("🚀  Payment Engine starting up | env=%s", settings.app_env)

    # Init Kafka producer
    try:
        kafka_producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "acks": "all",                  # wait for leader + all replicas
            "retries": 5,
            "retry.backoff.ms": 300,
            "enable.idempotence": True,     # exactly-once producer semantics
            "compression.type": "snappy",
            "linger.ms": 5,                 # small batching window
        })
        logger.info("✅  Kafka producer connected | brokers=%s", settings.kafka_bootstrap_servers)
    except KafkaException as e:
        logger.critical("❌  Kafka producer init failed: %s", e)
        raise

    # Verify DB connectivity
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        logger.info("✅  Postgres connected | url=%s", settings.database_url.split("@")[-1])
    except Exception as e:
        logger.critical("❌  Postgres connection failed: %s", e)
        raise

    yield  # app is running

    # Shutdown — flush any in-flight Kafka messages
    if kafka_producer:
        kafka_producer.flush(timeout=10)
        logger.info("🛑  Kafka producer flushed and closed")

    await engine.dispose()
    logger.info("🛑  Payment Engine shut down cleanly")


# ─────────────────────────────────────────────
# FastAPI app
# ─────────────────────────────────────────────
app = FastAPI(
    title="FinAI Bank — Payment Engine",
    description="UPI real-time payment processing, ISO 20022 parsing, state machine",
    version="0.1.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# Auto-instrument all routes → exposes /metrics for Prometheus
Instrumentator().instrument(app).expose(app)


# ─────────────────────────────────────────────
# Health check — checked by Docker, Kubernetes, load balancers
# ─────────────────────────────────────────────
@app.get("/health", tags=["ops"])
async def health():
    """
    Liveness + readiness probe.
    Returns 200 only when BOTH Postgres and Kafka are reachable.
    Returns 503 if either dependency is down.
    """
    status = {"service": "payment-engine", "version": "0.1.0", "postgres": False, "kafka": False}
    healthy = True

    # Check Postgres
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        status["postgres"] = True
    except Exception as e:
        logger.warning("Health: Postgres check failed: %s", e)
        healthy = False

    # Check Kafka (admin client metadata call)
    try:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
        metadata = admin.list_topics(timeout=3)
        status["kafka"] = True
        status["kafka_topics"] = len(metadata.topics)
    except Exception as e:
        logger.warning("Health: Kafka check failed: %s", e)
        healthy = False

    status["status"] = "ok" if healthy else "degraded"
    http_code = 200 if healthy else 503

    return JSONResponse(content=status, status_code=http_code)


# ─────────────────────────────────────────────
# API routers — wired in subsequent phases
# ─────────────────────────────────────────────
# from app.api.transactions import router as txn_router
# app.include_router(txn_router, prefix="/api/v1/transactions", tags=["transactions"])
#
# Uncomment as each Phase builds out the router.
# The stubs below are placeholders that return 501 until implemented.


@app.get("/api/v1/transactions", tags=["transactions"])
async def list_transactions():
    raise HTTPException(status_code=501, detail="Not implemented yet — Phase 2")


@app.post("/api/v1/transactions", tags=["transactions"], status_code=202)
async def create_transaction():
    raise HTTPException(status_code=501, detail="Not implemented yet — Phase 2")


@app.get("/api/v1/transactions/{txn_ref_id}", tags=["transactions"])
async def get_transaction(txn_ref_id: str):
    raise HTTPException(status_code=501, detail="Not implemented yet — Phase 2")