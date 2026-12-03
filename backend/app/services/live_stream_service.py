"""FastAPI live streaming service bridging Kafka analyzed-feedback to WebSockets."""

import asyncio
from datetime import datetime, timezone
import logging
import queue
import time

from backend.app.core.config import settings
from backend.app.core.metrics import QUEUE_SIZE
from backend.app.schemas.websocket import (
    CriticalAlertData,
    WebSocketEnvelope,
    WebSocketHealthResponse,
    WebSocketStatsResponse,
)
from backend.app.websocket.manager import ConnectionManager
from streaming.live_consumer import LiveFeedbackConsumer, LiveHandoffItem

logger = logging.getLogger(__name__)


class LiveStreamService:
    """Coordinates LiveFeedbackConsumer, ConnectionManager, and live alerts."""

    def __init__(
        self,
        *,
        manager: ConnectionManager | None = None,
        live_consumer: LiveFeedbackConsumer | None = None,
        enabled: bool | None = None,
    ) -> None:
        self.manager = manager or ConnectionManager()
        self.live_consumer = live_consumer or LiveFeedbackConsumer()
        self.enabled = settings.WEBSOCKET_ENABLED if enabled is None else enabled

        self._dispatch_task: asyncio.Task[None] | None = None
        self._started_at = time.monotonic()

        self.feedback_messages_broadcast = 0
        self.critical_alerts_generated = 0
        self.last_event_timestamp: datetime | None = None

    def startup(self) -> None:
        """Start heartbeat task, Kafka live consumer, and asyncio dispatcher."""
        self._started_at = time.monotonic()
        if not self.enabled:
            logger.info("LiveStreamService is disabled via WEBSOCKET_ENABLED=false.")
            return

        self.manager.start_heartbeat()
        try:
            self.live_consumer.start()
        except Exception as exc:
            logger.warning(
                "LiveFeedbackConsumer failed to start (degraded mode): %s",
                exc,
            )

        if self._dispatch_task is None or self._dispatch_task.done():
            self._dispatch_task = asyncio.create_task(
                self._dispatch_loop(),
                name="streamiq-live-ws-dispatch",
            )
        logger.info("LiveStreamService started.")

    async def shutdown(self) -> None:
        """Stop dispatcher, Kafka live consumer, and WebSocket connections."""
        if self._dispatch_task is not None:
            self._dispatch_task.cancel()
            try:
                await self._dispatch_task
            except asyncio.CancelledError:
                pass
            self._dispatch_task = None

        await asyncio.to_thread(self.live_consumer.stop, 5.0)
        await self.manager.shutdown()
        logger.info("LiveStreamService shut down.")

    async def process_handoff_item(self, item: LiveHandoffItem) -> None:
        """Broadcast an analyzed event (and critical alert if applicable) and ack."""
        event = item.event
        self.last_event_timestamp = datetime.now(timezone.utc)

        feedback_env = WebSocketEnvelope(
            type="feedback_analyzed",
            message_id=f"fb:{event.event_id}",
            timestamp=event.analysis_timestamp,
            data={
                "event": event.model_dump(mode="json"),
                "kafka": {
                    "topic": item.topic,
                    "partition": item.partition,
                    "offset": item.offset,
                },
            },
        )
        await self.manager.broadcast_feedback(event, feedback_env)
        self.feedback_messages_broadcast += 1

        if event.analysis.priority == "critical" or event.analysis.requires_escalation:
            alert_payload = CriticalAlertData(
                event_id=event.event_id,
                customer_id=event.customer_id,
                priority=event.analysis.priority,
                category=event.analysis.category,
                department=event.analysis.department,
                summary=event.analysis.summary,
                recommended_action=event.analysis.recommended_action,
                requires_escalation=event.analysis.requires_escalation,
                timestamp=event.analysis_timestamp,
            )
            alert_env = WebSocketEnvelope(
                type="critical_alert",
                message_id=f"alert:{event.event_id}",
                timestamp=event.analysis_timestamp,
                data=alert_payload.model_dump(mode="json"),
            )
            await self.manager.broadcast_feedback(event, alert_env)
            self.critical_alerts_generated += 1

        # Best-effort live broadcast accepted; acknowledge so Kafka offset can commit.
        self.live_consumer.acknowledge(item)

    async def _dispatch_loop(self) -> None:
        """Drain bounded Kafka-to-asyncio handoff queue without blocking event loop."""
        try:
            while True:
                drained = 0
                while drained < 20:
                    try:
                        item = self.live_consumer.handoff_queue.get_nowait()
                    except queue.Empty:
                        break
                    await self.process_handoff_item(item)
                    drained += 1

                QUEUE_SIZE.labels(service="fastapi", queue_name="live_handoff").set(
                    self.live_consumer.handoff_queue.qsize()
                )
                if drained == 0:
                    await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            pass

    def get_health(self) -> WebSocketHealthResponse:
        """Return WebSocket service and live Kafka consumer health status."""
        if not self.enabled:
            return WebSocketHealthResponse(
                status="disabled",
                websocket_enabled=False,
                live_consumer_running=False,
                kafka_connected=False,
                partitions_assigned=[],
                active_connections=self.manager.active_connections,
                last_event_timestamp=self.last_event_timestamp,
                message="WebSocket streaming is disabled.",
            )

        running = self.live_consumer.running
        connected = self.live_consumer.kafka_connected
        assigned = self.live_consumer.assigned_partitions
        status = "healthy" if (running and connected) else "degraded"
        msg = (
            "WebSocket live streaming is active."
            if status == "healthy"
            else "WebSocket service is running in degraded mode (Kafka consumer not connected)."
        )
        return WebSocketHealthResponse(
            status=status,
            websocket_enabled=True,
            live_consumer_running=running,
            kafka_connected=connected,
            partitions_assigned=assigned,
            active_connections=self.manager.active_connections,
            last_event_timestamp=self.last_event_timestamp,
            message=msg,
        )

    def get_stats(self) -> WebSocketStatsResponse:
        """Return observed process-local WebSocket & live streaming metrics."""
        return WebSocketStatsResponse(
            active_connections=self.manager.active_connections,
            total_connections_established=self.manager.total_connections_established,
            total_disconnections=self.manager.total_disconnections,
            kafka_events_received=self.live_consumer.events_received,
            feedback_messages_broadcast=self.feedback_messages_broadcast,
            critical_alerts_generated=self.critical_alerts_generated,
            successful_client_sends=self.manager.successful_client_sends,
            failed_client_sends=self.manager.failed_client_sends,
            slow_clients_disconnected=self.manager.slow_clients_disconnected,
            handoff_queue_size=self.live_consumer.handoff_queue.qsize(),
            consumer_lag=self.live_consumer.consumer_lag,
            uptime_seconds=round(time.monotonic() - self._started_at, 2),
        )
