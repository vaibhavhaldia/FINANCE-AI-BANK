"""
FinAI Bank — Crime Engine (STUB)
Module B: Financial Crime Detection (AML, Fraud, Velocity)

Phase 1: /health endpoint only.
Phase 3: XGBoost scorer + SHAP explainability + PSI drift.
"""

import logging
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic_settings import BaseSettings, SettingsConfigDict

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("crime-engine")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")
    app_env: str = "development"
    kafka_bootstrap_servers: str = "localhost:9092"
    database_url: str = "postgresql+asyncpg://finai:finai_secret@localhost:5432/finaibank"


settings = Settings()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    logger.info("🚀  Crime Engine starting (stub) | env=%s", settings.app_env)
    yield
    logger.info("🛑  Crime Engine shut down")


app = FastAPI(
    title="FinAI Bank — Crime Engine",
    description="Financial crime detection: AML, fraud scoring, SHAP explainability",
    version="0.1.0",
    lifespan=lifespan,
)

Instrumentator().instrument(app).expose(app)


@app.get("/health", tags=["ops"])
async def health():
    return JSONResponse(content={
        "service": "crime-engine",
        "version": "0.1.0",
        "status": "ok",
        "note": "Stub — full ML engine wired in Phase 3",
    })