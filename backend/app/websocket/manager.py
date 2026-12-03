"""Asyncio WebSocket connection manager with per-client bounded queues and sender tasks."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import time
import uuid

from fastapi import WebSocket

from backend.app.core.config import settings
from backend.app.core.metrics import (
    WEBSOCKET_BROADCAST_TOTAL,
    WEBSOCKET_CONNECTIONS_ACTIVE,
)
from backend.app.schemas.websocket import SubscriptionFilters, WebSocketEnvelope
from streaming.schemas import AnalyzedFeedbackEvent

logger = logging.getLogger(__name__)


@dataclass
class ClientConnection:
    """State for a single connected WebSocket client owned by the FastAPI loop."""

    connection_id: str
    websocket: WebSocket
    connected_at: datetime
    last_activity: float
    queue: asyncio.Queue[str]
    filters: SubscriptionFilters = field(default_factory=SubscriptionFilters)
    sender_task: asyncio.Task[None] | None = None
    closed: bool = False


class ConnectionManager:
    """Manages WebSocket clients, subscriptions, bounded queues, and heartbeats."""

    def __init__(
        self,
        *,
        max_connections: int | None = None,
        client_queue_size: int | None = None,
        send_timeout_seconds: float | None = None,
        heartbeat_interval_seconds: float | None = None,
        idle_timeout_seconds: float | None = None,
    ) -> None:
        self._max_connections = (
            settings.WEBSOCKET_MAX_CONNECTIONS
            if max_connections is None
            else max_connections
        )
        self._client_queue_size = (
            settings.WEBSOCKET_CLIENT_QUEUE_SIZE
            if client_queue_size is None
            else client_queue_size
        )
        self._send_timeout = (
            settings.WEBSOCKET_SEND_TIMEOUT_SECONDS
            if send_timeout_seconds is None
            else send_timeout_seconds
        )
        self._heartbeat_interval = (
            settings.WEBSOCKET_HEARTBEAT_INTERVAL_SECONDS
            if heartbeat_interval_seconds is None
            else heartbeat_interval_seconds
        )
        self._idle_timeout = (
            settings.WEBSOCKET_IDLE_TIMEOUT_SECONDS
            if idle_timeout_seconds is None
            else idle_timeout_seconds
        )

        self._clients: dict[str, ClientConnection] = {}
        self._heartbeat_task: asyncio.Task[None] | None = None

        self.total_connections_established = 0
        self.total_disconnections = 0
        self.successful_client_sends = 0
        self.failed_client_sends = 0
        self.slow_clients_disconnected = 0

    @property
    def active_connections(self) -> int:
        return len(self._clients)

    def start_heartbeat(self) -> None:
        """Start the single shared application-level heartbeat task."""
        if self._heartbeat_task is None or self._heartbeat_task.done():
            self._heartbeat_task = asyncio.create_task(
                self._heartbeat_loop(),
                name="streamiq-ws-heartbeat",
            )

    async def _heartbeat_loop(self) -> None:
        """Periodically emit JSON heartbeats and disconnect idle/stale clients."""
        try:
            while True:
                await asyncio.sleep(self._heartbeat_interval)
                now = time.monotonic()
                stale_ids = [
                    cid
                    for cid, client in self._clients.items()
                    if (now - client.last_activity) > self._idle_timeout
                ]
                for cid in stale_ids:
                    logger.info("Disconnecting idle WebSocket client connection_id=%s", cid)
                    await self.disconnect(cid, code=1001, reason="Idle timeout exceeded")

                if self._clients:
                    hb = WebSocketEnvelope(
                        type="heartbeat",
                        data={"active_connections": len(self._clients)},
                    )
                    await self.broadcast_envelope(hb)
        except asyncio.CancelledError:
            pass

    async def connect(self, websocket: WebSocket) -> ClientConnection | None:
        """Accept and register a WebSocket connection if under max_connections."""
        if len(self._clients) >= self._max_connections:
            await websocket.close(code=1013, reason="Maximum WebSocket connections reached")
            return None

        await websocket.accept()
        connection_id = str(uuid.uuid4())
        client = ClientConnection(
            connection_id=connection_id,
            websocket=websocket,
            connected_at=datetime.now(timezone.utc),
            last_activity=time.monotonic(),
            queue=asyncio.Queue(maxsize=self._client_queue_size),
        )
        client.sender_task = asyncio.create_task(
            self._client_sender_loop(client),
            name=f"streamiq-ws-sender-{connection_id[:8]}",
        )
        self._clients[connection_id] = client
        self.total_connections_established += 1
        WEBSOCKET_CONNECTIONS_ACTIVE.set(len(self._clients))

        logger.info(
            "WebSocket connected connection_id=%s active=%d",
            connection_id,
            len(self._clients),
        )
        welcome = WebSocketEnvelope(
            type="connection_established",
            data={
                "connection_id": connection_id,
                "heartbeat_interval_seconds": self._heartbeat_interval,
                "idle_timeout_seconds": self._idle_timeout,
                "filters": client.filters.model_dump(),
            },
        )
        await self.send_to_client(connection_id, welcome)
        return client

    async def _client_sender_loop(self, client: ClientConnection) -> None:
        """Serialize all outbound sends for a single WebSocket connection."""
        try:
            while not client.closed:
                payload = await client.queue.get()
                try:
                    await asyncio.wait_for(
                        client.websocket.send_text(payload),
                        timeout=self._send_timeout,
                    )
                    self.successful_client_sends += 1
                    WEBSOCKET_BROADCAST_TOTAL.labels(outcome="sent").inc()
                except asyncio.TimeoutError:
                    self.failed_client_sends += 1
                    self.slow_clients_disconnected += 1
                    WEBSOCKET_BROADCAST_TOTAL.labels(outcome="failed").inc()
                    logger.warning(
                        "Slow WebSocket client timed out on send; disconnecting connection_id=%s",
                        client.connection_id,
                    )
                    await self.disconnect(
                        client.connection_id,
                        code=1008,
                        reason="Send timeout exceeded; reconnect and refresh via REST.",
                    )
                    return
                except Exception:
                    self.failed_client_sends += 1
                    WEBSOCKET_BROADCAST_TOTAL.labels(outcome="failed").inc()
                    await self.disconnect(client.connection_id, code=1001)
                    return
        except asyncio.CancelledError:
            pass

    async def disconnect(
        self,
        connection_id: str,
        *,
        code: int = 1000,
        reason: str = "Closing connection",
    ) -> None:
        """Remove a client and clean up its sender task and WebSocket."""
        client = self._clients.pop(connection_id, None)
        if client is None:
            return
        WEBSOCKET_CONNECTIONS_ACTIVE.set(len(self._clients))
        if not client.closed:
            client.closed = True
            self.total_disconnections += 1
            try:
                await client.websocket.close(code=code, reason=reason)
            except Exception:
                pass
            if client.sender_task is not None and client.sender_task is not asyncio.current_task():
                client.sender_task.cancel()
            logger.info(
                "WebSocket disconnected connection_id=%s active=%d",
                connection_id,
                len(self._clients),
            )

    def mark_activity(self, connection_id: str) -> None:
        """Update last_activity timestamp on client command or heartbeat ack."""
        client = self._clients.get(connection_id)
        if client is not None:
            client.last_activity = time.monotonic()

    def update_subscription(
        self,
        connection_id: str,
        filters: SubscriptionFilters,
    ) -> bool:
        """Update per-client subscription filters without affecting other clients."""
        client = self._clients.get(connection_id)
        if client is None:
            return False
        client.filters = filters
        return True

    async def _enqueue_json(self, client: ClientConnection, payload: str) -> None:
        if client.closed:
            return
        try:
            client.queue.put_nowait(payload)
        except asyncio.QueueFull:
            self.failed_client_sends += 1
            self.slow_clients_disconnected += 1
            WEBSOCKET_BROADCAST_TOTAL.labels(outcome="dropped").inc()
            logger.warning(
                "WebSocket client queue full (size=%d); disconnecting slow client connection_id=%s",
                self._client_queue_size,
                client.connection_id,
            )
            await self.disconnect(
                client.connection_id,
                code=1008,
                reason="Client queue overflow; reconnect and refresh via REST.",
            )

    async def send_to_client(
        self,
        connection_id: str,
        envelope: WebSocketEnvelope,
    ) -> None:
        """Send a WebSocketEnvelope to a single registered client."""
        client = self._clients.get(connection_id)
        if client is not None:
            await self._enqueue_json(client, envelope.model_dump_json())

    async def broadcast_envelope(self, envelope: WebSocketEnvelope) -> int:
        """Broadcast a control/heartbeat envelope to matching clients."""
        payload = envelope.model_dump_json()
        targets = [
            c
            for c in list(self._clients.values())
            if c.filters.matches_event_type(envelope.type)
        ]
        for client in targets:
            await self._enqueue_json(client, payload)
        return len(targets)

    async def broadcast_feedback(
        self,
        event: AnalyzedFeedbackEvent,
        envelope: WebSocketEnvelope,
    ) -> int:
        """Broadcast a feedback_analyzed or critical_alert envelope to subscribed clients."""
        payload = envelope.model_dump_json()
        targets = [
            c
            for c in list(self._clients.values())
            if c.filters.matches_event_type(envelope.type)
            and c.filters.matches_feedback(event)
        ]
        for client in targets:
            await self._enqueue_json(client, payload)
        return len(targets)

    async def shutdown(self) -> None:
        """Stop heartbeat task and disconnect all active WebSocket clients cleanly."""
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None

        for cid in list(self._clients.keys()):
            await self.disconnect(cid, code=1001, reason="Server shutting down")
