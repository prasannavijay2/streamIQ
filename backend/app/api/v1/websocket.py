"""Version 1 WebSocket health and live streaming metrics endpoints."""

from typing import Annotated

from fastapi import APIRouter, Depends

from backend.app.api.dependencies import get_live_stream_service
from backend.app.schemas.websocket import (
    WebSocketHealthResponse,
    WebSocketStatsResponse,
)
from backend.app.services.live_stream_service import LiveStreamService

router = APIRouter(prefix="/websocket", tags=["WebSocket"])


@router.get("/health", response_model=WebSocketHealthResponse)
async def websocket_health(
    live_service: Annotated[LiveStreamService, Depends(get_live_stream_service)],
) -> WebSocketHealthResponse:
    """Return WebSocket service and live Kafka consumer health."""
    return live_service.get_health()


@router.get("/stats", response_model=WebSocketStatsResponse)
async def websocket_stats(
    live_service: Annotated[LiveStreamService, Depends(get_live_stream_service)],
) -> WebSocketStatsResponse:
    """Return process-local WebSocket connections and broadcast metrics."""
    return live_service.get_stats()
