"""Opt-in integration test for real Kafka analyzed-feedback -> WebSocket broadcast.

Uses a synthetic AnalyzedFeedbackEvent fixture (no Groq LLM calls).
Run explicitly:
    $env:RUN_WS_KAFKA_TESTS="1"; .\.venv\Scripts\python.exe -m pytest backend/tests/test_websocket_kafka_integration.py -v
"""

from datetime import datetime, timezone
import json
import os
import time
import uuid

from confluent_kafka import Producer
from fastapi.testclient import TestClient
import pytest

from backend.app.main import app
from streaming.kafka_config import get_processed_topic, get_producer_config
from streaming.schemas import AIAnalysis, AnalyzedFeedbackEvent


@pytest.mark.skipif(
    os.getenv("RUN_WS_KAFKA_TESTS") != "1",
    reason="Opt-in Kafka-to-WebSocket integration test (set RUN_WS_KAFKA_TESTS=1).",
)
def test_real_kafka_to_websocket_two_clients_and_critical_alert() -> None:
    """Publish synthetic AnalyzedFeedbackEvent to Kafka and verify both WS clients receive it."""
    event_id = f"ws-int-{uuid.uuid4()}"
    now = datetime.now(timezone.utc)
    analyzed = AnalyzedFeedbackEvent(
        event_id=event_id,
        customer_id="cust-ws-int-1",
        feedback="Synthetic integration test critical alert.",
        source="website",
        event_timestamp=now,
        analysis=AIAnalysis(
            sentiment="negative",
            category="security",
            priority="critical",
            emotion="concerned",
            summary="Synthetic critical security alert for WebSocket integration.",
            recommended_action="Verify alert delivery in dashboard.",
            department="security",
            requires_escalation=True,
            keywords=["security", "websocket", "integration"],
        ),
        analysis_timestamp=now,
        model_name="synthetic-fixture",
        processing_latency_ms=10.0,
        prompt_version="v1.0",
    )

    with TestClient(app) as client:
        # Wait for LiveFeedbackConsumer partition assignment
        for _ in range(30):
            h = client.get("/api/v1/websocket/health").json()
            if h["live_consumer_running"] and h["partitions_assigned"]:
                break
            time.sleep(0.3)
        assert h["partitions_assigned"], "LiveFeedbackConsumer did not receive partition assignment"

        with client.websocket_connect("/ws/feedback") as ws1, client.websocket_connect(
            "/ws/feedback"
        ) as ws2:
            assert json.loads(ws1.receive_text())["type"] == "connection_established"
            assert json.loads(ws2.receive_text())["type"] == "connection_established"

            producer = Producer(get_producer_config(client_id="streamiq-ws-int-fixture"))
            producer.produce(
                topic=get_processed_topic(),
                key=analyzed.customer_id.encode("utf-8"),
                value=analyzed.model_dump_json().encode("utf-8"),
            )
            producer.flush(10.0)

            ws1_fb = json.loads(ws1.receive_text())
            ws1_alert = json.loads(ws1.receive_text())
            ws2_fb = json.loads(ws2.receive_text())
            ws2_alert = json.loads(ws2.receive_text())

            assert ws1_fb["type"] == "feedback_analyzed"
            assert ws1_fb["data"]["event"]["event_id"] == event_id
            assert ws1_alert["type"] == "critical_alert"
            assert ws1_alert["data"]["event_id"] == event_id
            assert ws2_fb["data"]["event"]["event_id"] == event_id
            assert ws2_alert["data"]["event_id"] == event_id

        stats = client.get("/api/v1/websocket/stats").json()
        assert stats["kafka_events_received"] >= 1
        assert stats["feedback_messages_broadcast"] >= 1
        assert stats["critical_alerts_generated"] >= 1
        assert stats["successful_client_sends"] >= 4
