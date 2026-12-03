"""Prometheus metrics definitions and standalone worker metrics HTTP server."""

import logging
from wsgiref.simple_server import WSGIRequestHandler, make_server
import threading
from typing import Any

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    REGISTRY,
    generate_latest,
    make_wsgi_app,
)

from backend.app.core.config import settings

logger = logging.getLogger(__name__)

# FastAPI HTTP metrics
HTTP_REQUESTS_TOTAL = Counter(
    "streamiq_http_requests_total",
    "Total HTTP requests handled by FastAPI.",
    ["method", "route", "status_code"],
)
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "streamiq_http_request_duration_seconds",
    "HTTP request latency in seconds.",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

# Kafka producer metrics
KAFKA_PUBLISH_TOTAL = Counter(
    "streamiq_kafka_publish_total",
    "Kafka message publication outcomes.",
    ["service", "topic", "outcome"],
)

# AI / Groq inference metrics
AI_PROCESSING_TOTAL = Counter(
    "streamiq_ai_processing_total",
    "AI inference and event processing outcomes.",
    ["service", "outcome"],
)
AI_INFERENCE_DURATION_SECONDS = Histogram(
    "streamiq_ai_inference_duration_seconds",
    "Groq AI inference duration in seconds.",
    ["service", "model"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0),
)
AI_RETRIES_TOTAL = Counter(
    "streamiq_ai_retries_total",
    "Total AI retry attempts.",
    ["service", "category"],
)
AI_RATE_LIMITS_TOTAL = Counter(
    "streamiq_ai_rate_limits_total",
    "Total Groq rate limit (429) occurrences.",
    ["service"],
)
AI_TOKENS_TOTAL = Counter(
    "streamiq_ai_tokens_total",
    "Total AI tokens consumed.",
    ["service", "token_type"],
)

# Circuit breaker metrics (0=closed, 1=half_open, 2=open)
CIRCUIT_BREAKER_STATE = Gauge(
    "streamiq_circuit_breaker_state",
    "Process-local circuit breaker state (0=closed, 1=half_open, 2=open).",
    ["service", "breaker"],
)
CIRCUIT_BREAKER_TRANSITIONS_TOTAL = Counter(
    "streamiq_circuit_breaker_transitions_total",
    "Circuit breaker state transitions.",
    ["service", "breaker", "to_state"],
)

# DLQ metrics
DLQ_PUBLISHED_TOTAL = Counter(
    "streamiq_dlq_published_total",
    "Messages published to the dead-letter queue.",
    ["service", "stage", "error_code"],
)

# Kafka consumer lag metrics (collected by FastAPI lag monitor)
KAFKA_CONSUMER_LAG = Gauge(
    "streamiq_kafka_consumer_lag",
    "Kafka consumer partition lag (messages behind end offset).",
    ["group", "topic", "partition"],
)
KAFKA_CONSUMER_GROUP_TOTAL_LAG = Gauge(
    "streamiq_kafka_consumer_group_total_lag",
    "Total Kafka consumer group lag across partitions with known committed offsets.",
    ["group"],
)
KAFKA_CONSUMER_LAG_COLLECTION_ERRORS_TOTAL = Counter(
    "streamiq_kafka_consumer_lag_collection_errors_total",
    "Total errors encountered while collecting Kafka consumer lag.",
)

# PostgreSQL storage metrics
DB_INSERTS_TOTAL = Counter(
    "streamiq_db_inserts_total",
    "PostgreSQL analyzed feedback write outcomes.",
    ["outcome"],
)
DB_WRITE_DURATION_SECONDS = Histogram(
    "streamiq_db_write_duration_seconds",
    "PostgreSQL write duration in seconds.",
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

# WebSocket & queue metrics
WEBSOCKET_CONNECTIONS_ACTIVE = Gauge(
    "streamiq_websocket_connections_active",
    "Current number of active WebSocket connections.",
)
WEBSOCKET_BROADCAST_TOTAL = Counter(
    "streamiq_websocket_broadcast_total",
    "WebSocket broadcast delivery outcomes.",
    ["outcome"],
)
QUEUE_SIZE = Gauge(
    "streamiq_queue_size",
    "Current size of bounded internal queues.",
    ["service", "queue_name"],
)

# Worker uptime & activity metrics
WORKER_UPTIME_SECONDS = Gauge(
    "streamiq_worker_uptime_seconds",
    "Process uptime in seconds.",
    ["service"],
)
WORKER_IN_FLIGHT_EVENTS = Gauge(
    "streamiq_worker_in_flight_events",
    "Current number of in-flight events being processed.",
    ["service"],
)
WORKER_EVENTS_PROCESSED_TOTAL = Counter(
    "streamiq_worker_events_processed_total",
    "Total events processed by standalone workers.",
    ["service", "outcome"],
)


def render_prometheus_metrics() -> tuple[bytes, str]:
    """Render all registered Prometheus metrics in exposition format."""
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST


class _QuietHandler(WSGIRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return


class WorkerMetricsServer:
    """Lifecycle-managed HTTP /metrics server for standalone worker processes."""

    def __init__(self, *, host: str | None = None, port: int) -> None:
        self.host = host or settings.METRICS_HOST
        self.port = port
        self._server: Any = None
        self._thread: threading.Thread | None = None

    def start(self) -> bool:
        """Start the WSGI Prometheus metrics server in a daemon thread."""
        if not settings.METRICS_ENABLED:
            return False
        if self._server is not None:
            return True
        try:
            app = make_wsgi_app(REGISTRY)
            self._server = make_server(self.host, self.port, app, handler_class=_QuietHandler)
            self._thread = threading.Thread(
                target=self._server.serve_forever,
                name=f"metrics-http-{self.port}",
                daemon=True,
            )
            self._thread.start()
            logger.info(
                "Prometheus metrics server started on http://%s:%d/metrics",
                self.host,
                self.port,
            )
            return True
        except OSError as exc:
            logger.warning(
                "Unable to bind Prometheus metrics server on %s:%d (%s); continuing without HTTP metrics.",
                self.host,
                self.port,
                exc,
            )
            self._server = None
            self._thread = None
            return False

    def stop(self) -> None:
        """Shut down the metrics HTTP server cleanly."""
        if self._server is not None:
            try:
                self._server.shutdown()
                self._server.server_close()
            except Exception:
                pass
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
