"""Pydantic schemas for WebSocket messages, client subscriptions, and monitoring."""

from datetime import datetime, timezone
from typing import Any, Literal
import uuid

from pydantic import BaseModel, ConfigDict, Field

from streaming.schemas import (
    AnalyzedFeedbackEvent,
    CategoryType,
    DepartmentType,
    PriorityType,
    SentimentType,
)

WebSocketEventType = Literal[
    "connection_established",
    "feedback_analyzed",
    "critical_alert",
    "heartbeat",
    "subscription_updated",
    "stream_status",
    "error",
    "pong",
]

SubscribableEventType = Literal[
    "feedback_analyzed",
    "critical_alert",
    "heartbeat",
    "stream_status",
]


class SubscriptionFilters(BaseModel):
    """Per-client WebSocket subscription filters (AND across fields, OR within)."""

    model_config = ConfigDict(extra="forbid")

    sentiments: list[SentimentType] | None = None
    categories: list[CategoryType] | None = None
    priorities: list[PriorityType] | None = None
    departments: list[DepartmentType] | None = None
    requires_escalation: bool | None = None
    event_types: list[SubscribableEventType] | None = None

    def matches_event_type(self, msg_type: str) -> bool:
        """Return True if msg_type is enabled by event_types filter (or default)."""
        if self.event_types is None:
            return msg_type in {"feedback_analyzed", "critical_alert", "heartbeat", "stream_status"}
        return msg_type in self.event_types

    def matches_feedback(self, event: AnalyzedFeedbackEvent) -> bool:
        """Apply AND across filter fields and OR within each list field."""
        if self.sentiments and event.analysis.sentiment not in self.sentiments:
            return False
        if self.categories and event.analysis.category not in self.categories:
            return False
        if self.priorities and event.analysis.priority not in self.priorities:
            return False
        if self.departments and event.analysis.department not in self.departments:
            return False
        if (
            self.requires_escalation is not None
            and event.analysis.requires_escalation != self.requires_escalation
        ):
            return False
        return True


class ClientCommand(BaseModel):
    """Validated incoming WebSocket command from a browser client."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["ping", "subscribe", "clear_subscription", "heartbeat_ack"]
    filters: SubscriptionFilters | None = None


class CriticalAlertData(BaseModel):
    """Structured critical alert payload derived from AnalyzedFeedbackEvent."""

    event_id: str
    customer_id: str
    priority: PriorityType
    category: CategoryType
    department: DepartmentType
    summary: str
    recommended_action: str
    requires_escalation: bool
    timestamp: datetime


class WebSocketEnvelope(BaseModel):
    """Consistent JSON envelope for all outbound WebSocket messages."""

    type: WebSocketEventType
    message_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    schema_version: str = "1.0"
    data: dict[str, Any]


class WebSocketHealthResponse(BaseModel):
    """WebSocket and live Kafka consumer health response."""

    status: Literal["healthy", "degraded", "disabled"]
    websocket_enabled: bool
    live_consumer_running: bool
    kafka_connected: bool
    partitions_assigned: list[int]
    active_connections: int
    last_event_timestamp: datetime | None = None
    message: str


class WebSocketStatsResponse(BaseModel):
    """Process-local WebSocket & live streaming metrics."""

    scope: str = "process_local_fastapi_websocket"
    note: str = (
        "Successful socket writes do not guarantee browser rendering. "
        "Metrics are local to this FastAPI process."
    )
    active_connections: int
    total_connections_established: int
    total_disconnections: int
    kafka_events_received: int
    feedback_messages_broadcast: int
    critical_alerts_generated: int
    successful_client_sends: int
    failed_client_sends: int
    slow_clients_disconnected: int
    handoff_queue_size: int
    consumer_lag: int | None = None
    uptime_seconds: float
