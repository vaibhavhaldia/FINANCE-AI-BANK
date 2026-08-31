import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator
from sqlalchemy import text

from app.config import settings
from app.db import AsyncSessionLocal, close_db

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("kyc-service")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    logger.info("🚀  KYC Service starting | env=%s", settings.app_env)
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        logger.info("✅  Postgres connected")
    except Exception as e:
        logger.critical("❌  Postgres failed: %s", e)
        raise
    yield
    await close_db()
    logger.info("✅  KYC Service shut down cleanly")


app = FastAPI(
    title="FinAI Bank — KYC Service",
    description="VPA risk profiling, aggregates, and RBI STR exception reporting.",
    version="0.1.0",
    redirect_slashes=False,
    lifespan=lifespan,
)

Instrumentator().instrument(app).expose(app)

from app.api.profiles import router as profiles_router
from app.api.reports import router as reports_router

app.include_router(profiles_router, prefix="/api/v1/kyc", tags=["kyc"])
app.include_router(reports_router, prefix="/api/v1/kyc", tags=["reports"])


@app.get("/health", tags=["ops"])
async def health() -> JSONResponse:
    checks = {"service": "kyc-service", "env": settings.app_env, "postgres": False}
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        checks["postgres"] = True
    except Exception:
        pass
    checks["status"] = "ok" if checks["postgres"] else "degraded"
    return JSONResponse(content=checks, status_code=200 if checks["postgres"] else 503)
