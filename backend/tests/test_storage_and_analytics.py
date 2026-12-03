"""Unit tests for historical feedback, analytics, and database health APIs."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from fastapi.testclient import TestClient
import pytest
from sqlalchemy.exc import OperationalError

from backend.app.api.dependencies import (
    get_analytics_service,
    get_feedback_repository,
)
from backend.app.db.repository import FeedbackRepository
from backend.app.db.session import get_db_session
from backend.app.main import app
from backend.app.services.analytics_service import AnalyticsService


def _sample_orm_row(event_id: str = "evt-100") -> SimpleNamespace:
    now = datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)
    return SimpleNamespace(
        event_id=event_id,
        customer_id="cust-100",
        feedback="Fast support response!",
        source="website",
        event_timestamp=now,
        sentiment="positive",
        category="customer_support",
        priority="low",
        emotion="happy",
        summary="Customer praised fast support.",
        recommended_action="Thank support team.",
        department="customer_support",
        requires_escalation=False,
        keywords=["support", "fast"],
        model_name="openai/gpt-oss-20b",
        processing_latency_ms=250.0,
        input_tokens=110,
        output_tokens=35,
        total_tokens=145,
        prompt_version="v1.0",
        schema_version="1.0",
        analyzed_at=now,
        created_at=now,
        kafka_topic="analyzed-feedback",
        kafka_partition=0,
        kafka_offset=1,
    )


def test_historical_feedback_list_get_and_validation() -> None:
    """Verify GET /feedback pagination, sort validation, and GET /feedback/{id} 404."""
    mock_session = MagicMock()
    mock_repo = MagicMock(spec=FeedbackRepository)
    mock_repo.list_feedback = AsyncMock(return_value=([_sample_orm_row()], 1))
    mock_repo.get_by_event_id = AsyncMock(side_effect=[_sample_orm_row(), None])

    app.dependency_overrides[get_db_session] = lambda: mock_session
    app.dependency_overrides[get_feedback_repository] = lambda: mock_repo
    try:
        with TestClient(app) as client:
            r = client.get("/api/v1/feedback?page=1&page_size=10&sentiment=positive")
            assert r.status_code == 200
            body = r.json()
            assert body["total_records"] == 1
            assert body["items"][0]["event_id"] == "evt-100"

            # Invalid sort_by -> 400
            r_bad_sort = client.get("/api/v1/feedback?sort_by=drop_table")
            assert r_bad_sort.status_code == 400
            assert r_bad_sort.json()["error"]["code"] == "INVALID_INPUT"

            # Found by ID -> 200
            r_one = client.get("/api/v1/feedback/evt-100")
            assert r_one.status_code == 200
            assert r_one.json()["event_id"] == "evt-100"

            # Missing ID -> 404
            r_missing = client.get("/api/v1/feedback/nonexistent-id")
            assert r_missing.status_code == 404
            assert r_missing.json()["error"]["code"] == "NOT_FOUND"
    finally:
        app.dependency_overrides.clear()


def test_analytics_empty_dataset_and_nullable_tokens() -> None:
    """Verify AnalyticsService handles empty datasets without division by zero."""
    mock_session = MagicMock()
    overview_row = SimpleNamespace(
        total=0, pos=0, neg=0, neu=0, mix=0, high=0, crit=0, esc=0, avg_lat=None, sum_tok=None
    )
    perf_row = SimpleNamespace(
        cnt=0, avg_lat=None, min_lat=None, max_lat=None, p95_lat=None, in_tok=None, out_tok=None, tot_tok=None
    )

    res_overview = MagicMock()
    res_overview.one.return_value = overview_row
    res_top_cat = MagicMock()
    res_top_cat.first.return_value = None
    res_trends = MagicMock()
    res_trends.all.return_value = []
    res_perf = MagicMock()
    res_perf.one.return_value = perf_row
    res_models = MagicMock()
    res_models.all.return_value = []

    mock_session.execute = AsyncMock(
        side_effect=[res_overview, res_top_cat, res_trends, res_perf, res_models]
    )

    service = AnalyticsService()
    app.dependency_overrides[get_db_session] = lambda: mock_session
    app.dependency_overrides[get_analytics_service] = lambda: service
    try:
        with TestClient(app) as client:
            ov = client.get("/api/v1/analytics/overview")
            assert ov.status_code == 200
            assert ov.json()["total_analyzed"] == 0
            assert ov.json()["positive_percentage"] == 0.0
            assert ov.json()["avg_processing_latency_ms"] is None
            assert ov.json()["total_token_usage"] is None

            tr = client.get(
                "/api/v1/analytics/trends?interval=day&start_date=2026-12-01T00:00:00Z&end_date=2026-12-03T00:00:00Z"
            )
            assert tr.status_code == 200
            assert len(tr.json()["buckets"]) == 3
            assert all(b["total"] == 0 for b in tr.json()["buckets"])

            pf = client.get("/api/v1/analytics/ai-performance")
            assert pf.status_code == 200
            assert pf.json()["stored_event_count"] == 0
            assert pf.json()["total_tokens"] is None
    finally:
        app.dependency_overrides.clear()


def test_database_health_endpoint_success_and_503() -> None:
    """Verify GET /api/v1/database/health returns 200 when reachable and 503 on failure."""
    mock_session = MagicMock()
    mock_session.execute = AsyncMock(side_effect=[MagicMock(), OperationalError("SELECT 1", {}, Exception("down"))])

    app.dependency_overrides[get_db_session] = lambda: mock_session
    try:
        with TestClient(app) as client:
            ok = client.get("/api/v1/database/health")
            assert ok.status_code == 200
            assert ok.json()["database_available"] is True

            down = client.get("/api/v1/database/health")
            assert down.status_code == 503
            assert down.json()["error"]["code"] == "DATABASE_UNAVAILABLE"
            assert "streamiq_dev" not in down.text
    finally:
        app.dependency_overrides.clear()
