"""
FinAI Bank — Crime Engine
Module B: Real-time fraud scoring with XGBoost + SHAP + PSI drift detection.
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator
from sqlalchemy import text

from app.config import settings
from app.consumers.transaction import consume_loop, stop_consumer
from app.db import AsyncSessionLocal, close_db
from app.producers.alert import flush_producer, init_producer

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("crime-engine")

_consumer_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    global _consumer_task

    logger.info("🚀  Crime Engine starting | env=%s", settings.app_env)

    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        logger.info("✅  Postgres connected")
    except Exception as e:
        logger.critical("❌  Postgres failed: %s", e)
        raise

    try:
        init_producer()
        logger.info("✅  Kafka producer ready")
    except Exception as e:
        logger.critical("❌  Kafka producer failed: %s", e)
        raise

    _consumer_task = asyncio.create_task(consume_loop(), name="kafka-consumer-crime")
    logger.info("✅  Crime Engine consumer started | topic=%s", settings.kafka_topic_processed)

    yield

    logger.info("🛑  Shutting down Crime Engine...")
    stop_consumer()
    if _consumer_task and not _consumer_task.done():
        try:
            await asyncio.wait_for(_consumer_task, timeout=15.0)
        except asyncio.TimeoutError:
            _consumer_task.cancel()

    flush_producer(timeout=10.0)
    await close_db()
    logger.info("✅  Crime Engine shut down cleanly")


app = FastAPI(
    title="FinAI Bank — Crime Engine",
    description="Real-time UPI fraud scoring: XGBoost + SHAP explainability + PSI drift detection.",
    version="0.1.0",
    redirect_slashes=False,
    lifespan=lifespan,
)

Instrumentator().instrument(app).expose(app)


@app.get("/health", tags=["ops"])
async def health() -> JSONResponse:
    from app.consumers.transaction import _drift, _scorer
    checks = {
        "service": "crime-engine",
        "env": settings.app_env,
        "postgres": False,
        "consumer_running": _consumer_task is not None and not _consumer_task.done(),
        "model_loaded": _scorer is not None,
        "drift_window": _drift._window.__len__() if _drift else 0,
    }
    healthy = True

    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        checks["postgres"] = True
    except Exception:
        healthy = False

    if not checks["consumer_running"]:
        healthy = False

    checks["status"] = "ok" if healthy else "degraded"
    return JSONResponse(content=checks, status_code=200 if healthy else 503)


@app.get("/drift", tags=["ops"])
async def drift_report() -> JSONResponse:
    """Current PSI drift report across all features."""
    from app.consumers.transaction import _drift
    if _drift is None:
        return JSONResponse({"error": "scorer not initialised"}, status_code=503)
    return JSONResponse(_drift.compute_psi())