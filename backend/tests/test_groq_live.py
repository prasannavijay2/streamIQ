"""Opt-in live Groq API integration smoke test.

Run explicitly only when GROQ_API_KEY is configured and live calls are approved:
    $env:RUN_LIVE_GROQ_TESTS="1"; .\.venv\Scripts\python.exe -m pytest backend/tests/test_groq_live.py -v
"""

import os

from fastapi.testclient import TestClient
import pytest

from backend.app.main import app


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_GROQ_TESTS") != "1",
    reason="Opt-in live Groq API test (set RUN_LIVE_GROQ_TESTS=1 to run).",
)
def test_live_groq_health_and_analyze() -> None:
    """Verify live Groq Models API health and single feedback analysis."""
    with TestClient(app) as client:
        health = client.get("/api/v1/ai/health")
        assert health.status_code == 200
        assert health.json()["groq_available"] is True

        resp = client.post(
            "/api/v1/ai/analyze",
            json={
                "customer_id": "cust-live-ai-01",
                "feedback": "The dashboard is super fast, though CSV export is missing.",
                "source": "website",
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["analysis"]["sentiment"] in {"positive", "negative", "neutral", "mixed"}
        assert body["processing_latency_ms"] >= 0
