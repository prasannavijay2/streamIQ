"""Unit tests for StreamIQ FastAPI v1 endpoints, error handling, and KafkaService."""

import asyncio
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient
import pytest

from backend.app.api.dependencies import get_kafka_service
from backend.app.core.exceptions import (
    KafkaDeliveryError,
    KafkaDeliveryTimeoutError,
    KafkaQueueFullError,
    KafkaUnavailableError,
)
from backend.app.main import app
from backend.app.schemas.kafka import (
    KafkaHealthResponse,
    KafkaMetricsResponse,
    KafkaPartitionInfo,
    KafkaTopicInfo,
)
from backend.app.services.kafka_service import DeliveryConfirmation, KafkaService
from streaming.producer import FeedbackProducer
from streaming.schemas import FeedbackEvent


def _make_mock_kafka_service() -> MagicMock:
    mock_service = MagicMock(spec=KafkaService)
    mock_service.check_health.return_value = KafkaHealthResponse(
        status="healthy",
        kafka_available=True,
        broker_count=1,
        broker_ids=[1],
        message="Kafka cluster is reachable.",
    )
    mock_service.get_topics_metadata.return_value = [
        KafkaTopicInfo(
            name="raw-feedback",
            partition_count=3,
            replication_factor=1,
            partitions=[
                KafkaPartitionInfo(partition_id=0, leader=1, replicas=[1], isrs=[1])
            ],
        )
    ]
    mock_service.get_metrics.return_value = KafkaMetricsResponse(
        kafka_initialized=True,
        uptime_seconds=12.5,
        total_publish_attempts=5,
        confirmed_deliveries=4,
        confirmed_failures=1,
        unknown_outcomes=0,
        pending_deliveries=0,
        avg_confirmed_latency_ms=3.2,
    )
    return mock_service


@pytest.fixture
def api_client():
    """Provide a TestClient with mocked KafkaService dependency."""
    mock_service = _make_mock_kafka_service()
    app.dependency_overrides[get_kafka_service] = lambda: mock_service
    with TestClient(app) as client:
        yield client, mock_service
    app.dependency_overrides.clear()


def test_single_feedback_publish_success(api_client) -> None:
    """Verify POST /api/v1/feedback returns 202 with broker-confirmed metadata."""
    client, mock_service = api_client
    mock_service.publish_event.return_value = DeliveryConfirmation(
        topic="raw-feedback", partition=2, offset=42, latency_ms=4.1
    )

    resp = client.post(
        "/api/v1/feedback",
        json={"customer_id": "cust-10", "feedback": "Fast checkout!", "source": "website"},
        headers={"X-Request-ID": "req-single-123"},
    )
    assert resp.status_code == 202
    assert resp.headers["X-Request-ID"] == "req-single-123"
    data = resp.json()
    assert data["status"] == "accepted"
    assert data["topic"] == "raw-feedback"
    assert data["partition"] == 2
    assert data["offset"] == 42
    assert "not yet complete" in data["message"]


def test_batch_feedback_publish_success_and_partial_failure(api_client) -> None:
    """Verify batch endpoint returns 202 on full success and 207 on partial failure."""
    client, mock_service = api_client

    # Full success -> 202
    mock_service.publish_event.side_effect = [
        DeliveryConfirmation(topic="raw-feedback", partition=0, offset=1, latency_ms=2.0),
        DeliveryConfirmation(topic="raw-feedback", partition=1, offset=2, latency_ms=2.5),
    ]
    resp_ok = client.post(
        "/api/v1/feedback/batch",
        json={
            "events": [
                {"customer_id": "c1", "feedback": "Good", "source": "website"},
                {"customer_id": "c2", "feedback": "Great", "source": "email"},
            ]
        },
    )
    assert resp_ok.status_code == 202
    assert resp_ok.json()["delivered_count"] == 2
    assert resp_ok.json()["atomic"] is False

    # Partial failure -> 207
    mock_service.publish_event.side_effect = [
        DeliveryConfirmation(topic="raw-feedback", partition=0, offset=3, latency_ms=2.0),
        KafkaDeliveryError("Broker rejected"),
        KafkaDeliveryTimeoutError(),
    ]
    resp_partial = client.post(
        "/api/v1/feedback/batch",
        json={
            "events": [
                {"customer_id": "c1", "feedback": "Good", "source": "website"},
                {"customer_id": "c2", "feedback": "Broken", "source": "mobile_app"},
                {"customer_id": "c3", "feedback": "Slow", "source": "support_chat"},
            ]
        },
    )
    assert resp_partial.status_code == 207
    body = resp_partial.json()
    assert body["delivered_count"] == 1
    assert body["failed_count"] == 1
    assert body["unknown_count"] == 1


def test_validation_errors_and_error_envelope(api_client) -> None:
    """Verify whitespace feedback, invalid source, and oversized batch return 422 envelope."""
    client, _ = api_client

    # Whitespace-only feedback
    r1 = client.post(
        "/api/v1/feedback",
        json={"customer_id": "c1", "feedback": "   ", "source": "website"},
    )
    assert r1.status_code == 422
    b1 = r1.json()
    assert b1["success"] is False
    assert b1["error"]["code"] == "VALIDATION_ERROR"
    assert "request_id" in b1
    assert "timestamp" in b1

    # Invalid source
    r2 = client.post(
        "/api/v1/feedback",
        json={"customer_id": "c1", "feedback": "Hello", "source": "carrier_pigeon"},
    )
    assert r2.status_code == 422

    # Oversized batch (> 100)
    r3 = client.post(
        "/api/v1/feedback/batch",
        json={
            "events": [
                {"customer_id": f"c{i}", "feedback": "msg", "source": "website"}
                for i in range(101)
            ]
        },
    )
    assert r3.status_code == 422


def test_kafka_error_mappings(api_client) -> None:
    """Verify delivery failure, timeout, queue-full, and broker unavailability responses."""
    client, mock_service = api_client
    payload = {"customer_id": "c1", "feedback": "Test", "source": "website"}

    mock_service.publish_event.side_effect = KafkaDeliveryError()
    assert client.post("/api/v1/feedback", json=payload).status_code == 503

    mock_service.publish_event.side_effect = KafkaDeliveryTimeoutError()
    r_timeout = client.post("/api/v1/feedback", json=payload)
    assert r_timeout.status_code == 504
    assert r_timeout.json()["error"]["code"] == "KAFKA_DELIVERY_TIMEOUT"

    mock_service.publish_event.side_effect = KafkaQueueFullError()
    r_queue = client.post("/api/v1/feedback", json=payload)
    assert r_queue.status_code == 503
    assert r_queue.headers.get("Retry-After") == "1"

    mock_service.check_health.side_effect = KafkaUnavailableError()
    r_health = client.get("/api/v1/kafka/health")
    assert r_health.status_code == 503
    assert r_health.headers.get("Retry-After") == "5"


def test_kafka_monitoring_endpoints(api_client) -> None:
    """Verify /kafka/health, /kafka/topics, and /kafka/metrics endpoints."""
    client, _ = api_client

    h = client.get("/api/v1/kafka/health")
    assert h.status_code == 200
    assert h.json()["broker_count"] == 1

    t = client.get("/api/v1/kafka/topics")
    assert t.status_code == 200
    assert t.json()["topics"][0]["name"] == "raw-feedback"

    m = client.get("/api/v1/kafka/metrics")
    assert m.status_code == 200
    assert m.json()["scope"] == "process_local_fastapi_producer"
    assert m.json()["confirmed_deliveries"] == 4


def test_lifespan_initializes_and_shuts_down_kafka_service() -> None:
    """Verify FastAPI lifespan initializes KafkaService on startup and shuts down cleanly."""
    with patch("backend.app.main.KafkaService") as mock_cls:
        instance = mock_cls.return_value
        instance.shutdown = MagicMock(side_effect=lambda: asyncio.sleep(0))
        with TestClient(app) as client:
            resp = client.get("/health")
            assert resp.status_code == 200
        instance.startup.assert_called_once()
        instance.shutdown.assert_called_once()


def test_concurrent_kafka_service_publish_isolation() -> None:
    """Verify concurrent publish_event calls resolve their own futures without mixing."""

    async def _run_concurrent() -> None:
        mock_raw_producer = MagicMock()
        mock_raw_producer.flush.return_value = 0
        callbacks = []
        next_idx = 0

        def fake_produce(*args, **kwargs):
            nonlocal next_idx
            callbacks.append((kwargs["on_delivery"], next_idx))
            next_idx += 1

        def fake_poll(_timeout=0.0):
            while callbacks:
                cb, idx = callbacks.pop(0)
                msg = MagicMock()
                msg.topic.return_value = "raw-feedback"
                msg.partition.return_value = idx % 3
                msg.offset.return_value = 100 + idx
                cb(None, msg)
            return 0

        mock_raw_producer.produce.side_effect = fake_produce
        mock_raw_producer.poll.side_effect = fake_poll

        fp = FeedbackProducer(topic="raw-feedback", producer=mock_raw_producer)
        service = KafkaService(producer=fp, admin_client=MagicMock())
        service.startup()
        try:
            events = [
                FeedbackEvent(customer_id=f"c-{i}", feedback=f"msg-{i}", source="website")
                for i in range(10)
            ]
            results = await asyncio.gather(*(service.publish_event(e) for e in events))
            assert [r.offset for r in results] == list(range(100, 110))
            metrics = service.get_metrics()
            assert metrics.total_publish_attempts == 10
            assert metrics.confirmed_deliveries == 10
            assert metrics.pending_deliveries == 0
        finally:
            await service.shutdown()

    asyncio.run(_run_concurrent())
