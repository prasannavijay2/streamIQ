"""Version 1 PostgreSQL database health endpoint."""

import asyncio
import time
from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.config import settings
from backend.app.core.exceptions import DatabaseUnavailableError
from backend.app.db.session import get_db_session
from backend.app.schemas.analytics import DatabaseHealthResponse

router = APIRouter(prefix="/database", tags=["Database"])


@router.get(
    "/health",
    response_model=DatabaseHealthResponse,
    summary="Check PostgreSQL connectivity",
)
async def database_health(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> DatabaseHealthResponse:
    """Execute a bounded SELECT 1 query to verify PostgreSQL reachability."""
    start = time.monotonic()
    try:
        await asyncio.wait_for(
            session.execute(text("SELECT 1")),
            timeout=settings.DB_CONNECT_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        raise DatabaseUnavailableError(
            "PostgreSQL health check failed."
        ) from exc

    latency_ms = round((time.monotonic() - start) * 1000.0, 2)
    return DatabaseHealthResponse(
        status="healthy",
        database_available=True,
        latency_ms=latency_ms,
        message="PostgreSQL database is reachable.",
    )
