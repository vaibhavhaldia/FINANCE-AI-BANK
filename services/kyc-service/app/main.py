"""
FinAI Bank — KYC Service (STUB)
Module C: KYC Risk Scoring, RBI Reporting, Compliance Layer

Phase 1: /health endpoint only.
Phase 4: KYC risk score, PSI drift monitoring, RBI exception reports.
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
logger = logging.getLogger("kyc-service")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")
    app_env: str = "development"
    kafka_bootstrap_servers: str = "localhost:9092"
    database_url: str = "postgresql+asyncpg://finai:finai_secret@localhost:5432/finaibank"


settings = Settings()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator:
    logger.info("🚀  KYC Service starting (stub) | env=%s", settings.app_env)
    yield
    logger.info("🛑  KYC Service shut down")


app = FastAPI(
    title="FinAI Bank — KYC Service",
    description="KYC risk scoring, RBI exception reporting, PSI drift monitoring",
    version="0.1.0",
    lifespan=lifespan,
)

Instrumentator().instrument(app).expose(app)


@app.get("/health", tags=["ops"])
async def health():
    return JSONResponse(content={
        "service": "kyc-service",
        "version": "0.1.0",
        "status": "ok",
        "note": "Stub — full KYC engine wired in Phase 4",
    })