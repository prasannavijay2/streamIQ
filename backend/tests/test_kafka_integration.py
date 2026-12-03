"""Integration tests for FastAPI backend against live local Kafka infrastructure."""

from fastapi.testclient import TestClient

from backend.app.main import app


def test_live_kafka_health_topics_and_publish_flow() -> None:
    """Verify live Kafka health, topic metadata, single/batch publish, and metrics."""
    with TestClient(app) as client:
        health = client.get("/api/v1/kafka/health")
        assert health.status_code == 200
        assert health.json()["kafka_available"] is True
        assert health.json()["broker_count"] >= 1

        topics = client.get("/api/v1/kafka/topics")
        assert topics.status_code == 200
        topic_names = [t["name"] for t in topics.json()["topics"]]
        assert set(topic_names) == {"raw-feedback", "analyzed-feedback", "feedback-dlq"}

        single = client.post(
            "/api/v1/feedback",
            json={
                "customer_id": "cust-int-001",
                "feedback": "Integration test single feedback event.",
                "source": "website",
            },
        )
        assert single.status_code == 202
        s_body = single.json()
        assert s_body["topic"] == "raw-feedback"
        assert s_body["offset"] >= 0

        batch = client.post(
            "/api/v1/feedback/batch",
            json={
                "events": [
                    {
                        "customer_id": f"cust-int-{i}",
                        "feedback": f"Integration batch event {i}",
                        "source": "mobile_app",
                    }
                    for i in range(5)
                ]
            },
        )
        assert batch.status_code == 202
        b_body = batch.json()
        assert b_body["delivered_count"] == 5
        assert b_body["failed_count"] == 0

        metrics = client.get("/api/v1/kafka/metrics")
        assert metrics.status_code == 200
        m_body = metrics.json()
        assert m_body["confirmed_deliveries"] >= 6
        assert m_body["pending_deliveries"] == 0
