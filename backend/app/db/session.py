"""Async SQLAlchemy 2.x engine, session factory, and FastAPI dependency."""

import asyncio
from collections.abc import AsyncGenerator
import sys

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from backend.app.core.config import settings

# Psycopg 3 async requires SelectorEventLoop on Windows.
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def build_async_engine(database_url: str | None = None) -> AsyncEngine:
    """Create a configured SQLAlchemy AsyncEngine for PostgreSQL + Psycopg 3."""
    return create_async_engine(
        database_url or settings.DATABASE_URL,
        pool_size=settings.DB_POOL_SIZE,
        max_overflow=settings.DB_MAX_OVERFLOW,
        pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS,
        pool_pre_ping=True,
        echo=settings.DB_ECHO,
        connect_args={"connect_timeout": settings.DB_CONNECT_TIMEOUT_SECONDS},
    )


engine: AsyncEngine = build_async_engine()
AsyncSessionFactory = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
)


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """Provide a scoped AsyncSession per request with rollback on failure."""
    async with AsyncSessionFactory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


async def dispose_engine(target_engine: AsyncEngine | None = None) -> None:
    """Dispose SQLAlchemy connection pool cleanly during shutdown."""
    await (target_engine or engine).dispose()
