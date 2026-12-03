"""Phase 13 tests for deterministic Mock AI provider, config, and health regressions."""

import asyncio
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient
import pytest

from backend.app.core.exceptions import AIConfigurationError
from backend.app.db.session import get_db_session
from backend.app.main import app
from backend.app.services.ai_service import AIService
from backend.app.services.groq_service import GroqService
from backend.app.services.lag_monitor import ConsumerLagMonitor
from streaming.schemas import FeedbackEvent


def test_mock_ai_provider_sentiments_and_critical_escalation() -> None:
    async def _run() -> None:
        svc = GroqService(api_key="", ai_provider="mock", service_name="test-mock")
        svc.startup()
        ai = AIService(groq_service=svc)

        pos = await ai.analyze_event(
            FeedbackEvent(customer_id="c1", feedback="The dashboard is super fast and great!", source="website")
        )
        assert pos.analysis.sentiment == "positive"
        assert pos.model_name == "mock-deterministic"
        assert pos.input_tokens == 0

        neg = await ai.analyze_event(
            FeedbackEvent(customer_id="c2", feedback="The app crashes with a bug.", source="mobile_app")
        )
        assert neg.analysis.sentiment == "negative"

        mix = await ai.analyze_event(
            FeedbackEvent(customer_id="c3", feedback="Features are great, however the export is slow.", source="email")
        )
        assert mix.analysis.sentiment == "mixed"

        neu = await ai.analyze_event(
            FeedbackEvent(customer_id="c4", feedback="Where can I download my monthly statement?", source="website")
        )
        assert neu.analysis.sentiment == "neutral"

        crit = await ai.analyze_event(
            FeedbackEvent(
                customer_id="c5",
                feedback="I received a login alert from an unfamiliar IP—lock my sessions immediately!",
                source="support_chat",
            )
        )
        assert crit.analysis.priority == "critical"
        assert crit.analysis.requires_escalation is True

        health = await svc.check_health()
        assert health.ai_provider == "mock"
        assert health.configured is True
        assert health.groq_available is False

    asyncio.run(_run())


def test_groq_mode_never_falls_back_to_mock_when_unconfigured() -> None:
    async def _run() -> None:
        svc = GroqService(api_key="", ai_provider="groq", service_name="test-groq")
        svc.startup()
        with pytest.raises(AIConfigurationError):
            await svc.analyze_feedback("sys", "Great product!")

    asyncio.run(_run())


def test_database_health_regression_with_mocked_session(monkeypatch) -> None:
    monkeypatch.setattr(ConsumerLagMonitor, "start", lambda self: None)

    async def _fake_db():
        session = AsyncMock()
        session.execute = AsyncMock(return_value=1)
        yield session

    app.dependency_overrides[get_db_session] = _fake_db
    try:
        client = TestClient(app)
        resp = client.get("/api/v1/database/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "healthy"
        assert resp.json()["database_available"] is True
    finally:
        app.dependency_overrides.clear()
