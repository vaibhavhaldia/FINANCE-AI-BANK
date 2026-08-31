"""
Database engine + session factory — payment-engine.

Single source of truth for all Postgres connectivity.
Import `get_session` as a FastAPI dependency in routers.
Import `AsyncSessionLocal` directly in background consumers.
"""

from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings

# ─────────────────────────────────────────────
# Engine — one instance for the entire process lifetime.
# pool_pre_ping drops stale connections silently (handles
# Postgres restarts without crashing the service).
# ─────────────────────────────────────────────
engine = create_async_engine(
    settings.database_url,
    pool_size=10,           # base connections kept open
    max_overflow=20,        # extra connections under load
    pool_pre_ping=True,     # verify connection alive before use
    echo=(settings.app_env == "development"),  # log SQL in dev only
)

# ─────────────────────────────────────────────
# Session factory — call AsyncSessionLocal() to open a session.
# expire_on_commit=False: ORM objects remain usable after commit.
# Without this, accessing a field after commit triggers a lazy
# load which fails in async context.
# ─────────────────────────────────────────────
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


# ─────────────────────────────────────────────
# FastAPI dependency — use in routers with Depends(get_session).
# Guarantees the session is closed even if the handler raises.
# ─────────────────────────────────────────────
async def get_session() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


# ─────────────────────────────────────────────
# Teardown — called in lifespan shutdown.
# ─────────────────────────────────────────────
async def close_db() -> None:
    await engine.dispose()