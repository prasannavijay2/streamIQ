"""Opt-in PostgreSQL integration tests using an isolated schema.

Run after PostgreSQL is started and migrations are applied:
    $env:RUN_POSTGRES_TESTS="1"; .\.venv\Scripts\python.exe -m pytest backend/tests/test_postgres_integration.py -v
"""

import asyncio
from datetime import datetime, timezone
import os

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from backend.app.db.base import Base
from backend.app.db.repository import FeedbackRepository
from backend.app.db.session import build_async_engine
from backend.app.services.analytics_service import AnalyticsService
from streaming.schemas import AIAnalysis, AnalyzedFeedbackEvent

ISOLATED_SCHEMA = "streamiq_test_iso"


@pytest.mark.skipif(
    os.getenv("RUN_POSTGRES_TESTS") != "1",
    reason="Opt-in PostgreSQL integration test (set RUN_POSTGRES_TESTS=1 to run).",
)
def test_postgres_jsonb_conflict_and_analytics_isolated_schema() -> None:
    """Verify real PostgreSQL JSONB, ON CONFLICT DO NOTHING, and SQL aggregations."""

    async def _run() -> None:
        engine = build_async_engine()
        async with engine.begin() as conn:
            await conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {ISOLATED_SCHEMA}"))
            await conn.execute(text(f"SET LOCAL search_path TO {ISOLATED_SCHEMA}"))
            await conn.run_sync(Base.metadata.create_all)

        factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
        repo = FeedbackRepository()
        analytics = AnalyticsService(repository=repo)

        ev1 = AnalyzedFeedbackEvent(
            event_id="iso-evt-1",
            customer_id="cust-iso-1",
            feedback="Great analytics speed!",
            source="website",
            event_timestamp=datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc),
            analysis=AIAnalysis(
                sentiment="positive",
                category="product_feedback",
                priority="low",
                emotion="happy",
                summary="Praised analytics speed.",
                recommended_action="Note positive feedback.",
                department="product",
                requires_escalation=False,
                keywords=["analytics", "speed"],
            ),
            analysis_timestamp=datetime(2026, 12, 2, 10, 0, 1, tzinfo=timezone.utc),
            model_name="openai/gpt-oss-20b",
            processing_latency_ms=400.0,
            prompt_version="v1.0",
            input_tokens=100,
            output_tokens=40,
            total_tokens=140,
        )
        ev2 = AnalyzedFeedbackEvent(
            event_id="iso-evt-2",
            customer_id="cust-iso-2",
            feedback="Unauthorized login alert!",
            source="email",
            event_timestamp=datetime(2026, 12, 2, 11, 0, 0, tzinfo=timezone.utc),
            analysis=AIAnalysis(
                sentiment="negative",
                category="security",
                priority="critical",
                emotion="concerned",
                summary="Reported unauthorized login alert.",
                recommended_action="Escalate to security team.",
                department="security",
                requires_escalation=True,
                keywords=["security", "login"],
            ),
            analysis_timestamp=datetime(2026, 12, 2, 11, 0, 1, tzinfo=timezone.utc),
            model_name="openai/gpt-oss-20b",
            processing_latency_ms=600.0,
            prompt_version="v1.0",
            input_tokens=120,
            output_tokens=50,
            total_tokens=170,
        )

        try:
            async with factory() as session:
                await session.execute(text(f"SET LOCAL search_path TO {ISOLATED_SCHEMA}"))
                ins1 = await repo.insert_analyzed_feedback(
                    session, ev1, kafka_topic="analyzed-feedback", kafka_partition=0, kafka_offset=0
                )
                ins1_dup = await repo.insert_analyzed_feedback(
                    session, ev1, kafka_topic="analyzed-feedback", kafka_partition=0, kafka_offset=1
                )
                ins2 = await repo.insert_analyzed_feedback(
                    session, ev2, kafka_topic="analyzed-feedback", kafka_partition=1, kafka_offset=0
                )
                await session.commit()

                assert ins1 is True
                assert ins1_dup is False
                assert ins2 is True

            async with factory() as session:
                await session.execute(text(f"SET LOCAL search_path TO {ISOLATED_SCHEMA}"))
                fetched = await repo.get_by_event_id(session, "iso-evt-1")
                assert fetched is not None
                assert fetched.keywords == ["analytics", "speed"]

                rows, total = await repo.list_feedback(session, requires_escalation=True)
                assert total == 1
                assert rows[0].event_id == "iso-evt-2"

                ov = await analytics.get_overview(session)
                assert ov.total_analyzed == 2
                assert ov.positive_percentage == 50.0
                assert ov.escalation_count == 1
                assert ov.total_token_usage == 310

                perf = await analytics.get_ai_performance(session)
                assert perf.stored_event_count == 2
                assert perf.avg_latency_ms == 500.0
        finally:
            async with engine.begin() as conn:
                await conn.execute(text(f"DROP SCHEMA IF EXISTS {ISOLATED_SCHEMA} CASCADE"))
            await engine.dispose()

    asyncio.run(_run())
