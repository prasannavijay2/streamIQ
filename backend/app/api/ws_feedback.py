"""WebSocket endpoint for real-time AI-analyzed feedback streaming."""

from collections import deque
import json
import logging
import time
from typing import Annotated

from fastapi import APIRouter, Depends, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from backend.app.api.dependencies import get_live_stream_service
from backend.app.core.config import settings
from backend.app.schemas.websocket import (
    ClientCommand,
    SubscriptionFilters,
    WebSocketEnvelope,
)
from backend.app.services.live_stream_service import LiveStreamService

logger = logging.getLogger(__name__)

router = APIRouter(tags=["WebSocket"])


def _is_origin_allowed(origin: str | None) -> bool:
    """Validate browser Origin header against configured localhost origins."""
    if origin is None:
        # Allow non-browser / local CLI clients without an Origin header.
        return True
    return origin in settings.websocket_allowed_origins_list


@router.websocket("/ws/feedback")
async def websocket_feedback(
    websocket: WebSocket,
    live_service: Annotated[LiveStreamService, Depends(get_live_stream_service)],
) -> None:
    """Real-time WebSocket stream for analyzed feedback and critical alerts."""
    if not settings.WEBSOCKET_ENABLED:
        await websocket.close(code=1013, reason="WebSocket service is disabled")
        return

    origin = websocket.headers.get("origin")
    if not _is_origin_allowed(origin):
        logger.warning("Rejected WebSocket connection from disallowed origin=%s", origin)
        await websocket.close(code=1008, reason="Origin not allowed")
        return

    manager = live_service.manager
    client = await manager.connect(websocket)
    if client is None:
        return

    command_timestamps: deque[float] = deque()

    try:
        while True:
            raw_text = await websocket.receive_text()
            if len(raw_text.encode("utf-8")) > settings.WEBSOCKET_MAX_MESSAGE_BYTES:
                await manager.send_to_client(
                    client.connection_id,
                    WebSocketEnvelope(
                        type="error",
                        data={
                            "code": "MESSAGE_TOO_LARGE",
                            "message": "Incoming message exceeds maximum allowed byte size.",
                        },
                    ),
                )
                await manager.disconnect(
                    client.connection_id, code=1009, reason="Message too large"
                )
                return

            now = time.monotonic()
            while command_timestamps and now - command_timestamps[0] > 10.0:
                command_timestamps.popleft()
            if len(command_timestamps) >= 20:
                await manager.send_to_client(
                    client.connection_id,
                    WebSocketEnvelope(
                        type="error",
                        data={
                            "code": "RATE_LIMITED",
                            "message": "Too many commands; slow down.",
                        },
                    ),
                )
                continue
            command_timestamps.append(now)

            manager.mark_activity(client.connection_id)

            try:
                parsed = json.loads(raw_text)
                cmd = ClientCommand.model_validate(parsed)
            except (json.JSONDecodeError, ValidationError):
                await manager.send_to_client(
                    client.connection_id,
                    WebSocketEnvelope(
                        type="error",
                        data={
                            "code": "INVALID_COMMAND",
                            "message": "Malformed JSON or unsupported client command.",
                        },
                    ),
                )
                continue

            if cmd.type == "ping":
                await manager.send_to_client(
                    client.connection_id,
                    WebSocketEnvelope(type="pong", data={"status": "ok"}),
                )
            elif cmd.type == "heartbeat_ack":
                continue
            elif cmd.type == "subscribe":
                new_filters = cmd.filters or SubscriptionFilters()
                manager.update_subscription(client.connection_id, new_filters)
                await manager.send_to_client(
                    client.connection_id,
                    WebSocketEnvelope(
                        type="subscription_updated",
                        data={"filters": new_filters.model_dump()},
                    ),
                )
            elif cmd.type == "clear_subscription":
                empty_filters = SubscriptionFilters()
                manager.update_subscription(client.connection_id, empty_filters)
                await manager.send_to_client(
                    client.connection_id,
                    WebSocketEnvelope(
                        type="subscription_updated",
                        data={"filters": empty_filters.model_dump()},
                    ),
                )
    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(client.connection_id)
