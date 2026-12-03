"""Phase 12 reliability, failure simulation, lag monitoring, logging, and metrics tests."""

import asyncio
from datetime import datetime, timezone
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from fastapi.testclient import TestClient

from backend.app.core.exceptions import (
    AIAuthenticationError,
    AIInvalidOutputError,
    AIProviderError,
    AIRateLimitError,
    AITimeoutError,
    CircuitBreakerOpenError,
)
from backend.app.core.logging import StructuredFormatter, sanitize_log_text
from backend.app.core.metrics import render_prometheus_metrics
from backend.app.core.reliability import (
    AsyncCircuitBreaker,
    CircuitState,
    FailureCategory,
    classify_failure,
    compute_backoff_delay,
    retry_async,
)
from backend.app.db.repository import FeedbackRepository
from backend.app.main import app
from backend.app.services.groq_service import GroqService
from backend.app.services.lag_monitor import ConsumerLagMonitor
from streaming.ai_processor import AIStreamProcessor
from streaming.dlq_handler import DeadLetterHandler
from streaming.schemas import AIAnalysis, AnalyzedFeedbackEvent, DeadLetterEvent, FeedbackEvent
from streaming.storage_consumer import FeedbackStorageConsumer


def _fake_clock(initial: float = 100.0):
    now = [initial]

    def clock() -> float:
        return now[0]

    def advance(dt: float) -> None:
        now[0] += dt

    return clock, advance


def _sample_analysis() -> AIAnalysis:
    return AIAnalysis(
        sentiment="negative",
        category="technical_issue",
        priority="high",
        emotion="frustrated",
        summary="Mobile app crashes on PDF attachment open.",
        recommended_action="Investigate PDF renderer crash on mobile.",
        department="technical_support",
        requires_escalation=False,
        keywords=["mobile", "crash", "pdf"],
    )


def _sample_analyzed_event(event_id: str = "evt-p12-1") -> AnalyzedFeedbackEvent:
    now = datetime.now(timezone.utc)
    return AnalyzedFeedbackEvent(
        event_id=event_id,
        customer_id="cust-p12",
        feedback="Mobile app crashes when opening PDF attachment.",
        source="mobile_app",
        event_timestamp=now,
        analysis=_sample_analysis(),
        analysis_timestamp=now,
        model_name="openai/gpt-oss-20b",
        processing_latency_ms=42.5,
        prompt_version="v1",
        input_tokens=100,
        output_tokens=50,
        total_tokens=150,
    )


def test_failure_classification_categories() -> None:
    assert classify_failure(AIRateLimitError(retry_after=2)).category == FailureCategory.RATE_LIMIT
    assert classify_failure(AITimeoutError()).category == FailureCategory.TRANSIENT_INFRA
    assert classify_failure(AIProviderError()).trip_circuit_breaker is True
    assert classify_failure(AIInvalidOutputError()).dlq_eligible is True
    assert classify_failure(ValueError("bad json")).category == FailureCategory.PERMANENT_VALIDATION
    auth = classify_failure(AIAuthenticationError())
    assert auth.category == FailureCategory.AUTH_OR_CONFIG
    assert auth.stop_worker is True
    assert auth.dlq_eligible is False


def test_backoff_and_retry_after_floor() -> None:
    delay = compute_backoff_delay(
        0,
        base_delay_seconds=1.0,
        max_delay_seconds=10.0,
        retry_after_seconds=4.0,
        jitter_fn=lambda _a, _b: 0.2,
    )
    assert delay == 4.0


def test_retry_async_exhaustion_and_cancellation() -> None:
    async def _run() -> None:
        clock, advance = _fake_clock(0.0)
        calls = 0

        async def always_timeout() -> None:
            nonlocal calls
            calls += 1
            raise AITimeoutError("timed out")

        async def fake_sleep(dt: float) -> None:
            advance(dt)

        with pytest.raises(AITimeoutError):
            await retry_async(
                always_timeout,
                max_retries=2,
                base_delay_seconds=1.0,
                max_delay_seconds=4.0,
                max_elapsed_seconds=30.0,
                clock=clock,
                sleep=fake_sleep,
                jitter_fn=lambda _a, b: b,
            )
        assert calls == 3  # 1 initial + 2 retries

        stop = asyncio.Event()
        stop.set()
        with pytest.raises(asyncio.CancelledError):
            await retry_async(
                always_timeout,
                max_retries=2,
                base_delay_seconds=1.0,
                max_delay_seconds=4.0,
                max_elapsed_seconds=30.0,
                stop_event=stop,
            )

    asyncio.run(_run())


def test_circuit_breaker_transitions_and_half_open_concurrency() -> None:
    async def _run() -> None:
        clock, advance = _fake_clock(10.0)
        cb = AsyncCircuitBreaker(
            failure_threshold=2,
            recovery_timeout_seconds=15.0,
            half_open_max_calls=1,
            clock=clock,
        )
        assert cb.snapshot().state == CircuitState.CLOSED

        # Non-qualifying input failures must not open the breaker
        await cb.record_failure(qualifies=False)
        await cb.record_failure(qualifies=False)
        assert cb.snapshot().state == CircuitState.CLOSED

        # Two qualifying failures open the breaker
        await cb.record_failure(qualifies=True)
        await cb.record_failure(qualifies=True)
        assert cb.snapshot().state == CircuitState.OPEN

        with pytest.raises(CircuitBreakerOpenError):
            await cb.before_call()

        # Advance past recovery timeout -> HALF_OPEN allows 1 probe, blocks concurrent 2nd
        advance(16.0)
        is_probe = await cb.before_call()
        assert is_probe is True
        assert cb.snapshot().state == CircuitState.HALF_OPEN

        with pytest.raises(CircuitBreakerOpenError):
            await cb.before_call()

        # Probe failure reopens circuit
        await cb.record_failure(qualifies=True, is_probe=True)
        assert cb.snapshot().state == CircuitState.OPEN

        # Second recovery -> probe succeeds -> CLOSED
        advance(16.0)
        is_probe = await cb.before_call()
        await cb.record_success(is_probe=is_probe)
        assert cb.snapshot().state == CircuitState.CLOSED

    asyncio.run(_run())


def test_groq_failure_simulations_429_503_timeout_invalid_output() -> None:
    async def _run() -> None:
        req = httpx.Request("POST", "https://api.groq.com/openai/v1/chat/completions")
        resp_429 = httpx.Response(429, headers={"retry-after": "1"}, request=req)
        resp_503 = httpx.Response(503, request=req)

        import groq

        fake_client = MagicMock()
        # 429 then 503 then valid completion
        valid_json = _sample_analysis().model_dump_json()
        valid_resp = SimpleNamespace(
            choices=[SimpleNamespace(finish_reason="stop", message=SimpleNamespace(content=valid_json, refusal=None))],
            usage=SimpleNamespace(prompt_tokens=10, completion_tokens=20, total_tokens=30),
        )
        fake_client.chat.completions.create = AsyncMock(
            side_effect=[
                groq.RateLimitError("rate limited", response=resp_429, body=None),
                groq.InternalServerError("unavailable", response=resp_503, body=None),
                valid_resp,
            ]
        )
        svc = GroqService(
            client=fake_client,
            max_retries=3,
            base_delay_seconds=0.01,
            max_delay_seconds=0.02,
            sleep=AsyncMock(),
        )
        svc.startup()
        res = await svc.analyze_feedback("sys", "user")
        assert res.analysis.sentiment == "negative"
        assert svc.get_metrics().retry_count == 2
        assert svc.get_metrics().rate_limit_errors == 1

        # Invalid AI output -> AIInvalidOutputError (does not trip circuit breaker)
        bad_resp = SimpleNamespace(
            choices=[SimpleNamespace(finish_reason="stop", message=SimpleNamespace(content='{"bad":1}', refusal=None))],
            usage=None,
        )
        fake_client.chat.completions.create = AsyncMock(return_value=bad_resp)
        with pytest.raises(AIInvalidOutputError):
            await svc.analyze_feedback("sys", "user")
        assert svc.get_circuit_breaker_snapshot().state == CircuitState.CLOSED

    asyncio.run(_run())


def test_dlq_schema_redaction_and_loop_prevention() -> None:
    fake_producer = MagicMock()

    def _produce(**kwargs):
        msg = MagicMock()
        msg.topic.return_value = "feedback-dlq"
        msg.partition.return_value = 0
        msg.offset.return_value = 9
        kwargs["on_delivery"](None, msg)

    fake_producer.produce.side_effect = _produce
    fake_producer.flush.return_value = 0

    handler = DeadLetterHandler(producer=fake_producer, service_name="test-worker")
    dlq = handler.publish_dlq(
        original_topic="raw-feedback",
        original_partition=1,
        original_offset=42,
        failure_stage="validation",
        error_code="INVALID_PAYLOAD",
        error_message="Bad payload with key gsk_secret1234567890",
        consumer_group="ai-processing-group",
        error_type="ValidationError",
        event_id="evt-dlq-1",
        raw_payload=b'{"feedback":"Bearer secret_tok_123"}',
    )
    assert isinstance(dlq, DeadLetterEvent)
    assert dlq.failure_id
    assert dlq.schema_version == "1.1"
    assert "gsk_" not in dlq.error_message
    assert "secret_tok_123" not in (dlq.original_payload or "")

    # Loop guard: refusing DLQ -> DLQ
    with pytest.raises(ValueError):
        handler.publish_dlq(
            original_topic="feedback-dlq",
            original_partition=0,
            original_offset=1,
            failure_stage="validation",
            error_code="LOOP",
            error_message="loop",
        )


def test_ai_processor_circuit_open_does_not_commit_offset() -> None:
    async def _run() -> None:
        fake_consumer = MagicMock()
        fake_producer = MagicMock()
        fake_dlq = MagicMock()
        fake_ai = MagicMock()
        fake_ai.analyze_event = AsyncMock(side_effect=CircuitBreakerOpenError("OPEN"))

        proc = AIStreamProcessor(
            consumer=fake_consumer,
            output_producer=fake_producer,
            dlq_handler=fake_dlq,
            ai_service=fake_ai,
            enable_metrics_server=False,
        )
        proc._owned_partitions = {("raw-feedback", 0)}
        evt = FeedbackEvent(customer_id="c1", feedback="Payment failed twice!", source="website")
        await proc._process_message(
            topic="raw-feedback",
            partition=0,
            offset=7,
            raw_value=evt.to_json_bytes(),
            stop_event=asyncio.Event(),
        )
        proc._drain_completions()
        fake_consumer.commit.assert_not_called()
        fake_consumer.seek.assert_called_once()
        assert ("raw-feedback", 0) in proc._circuit_paused_partitions

    asyncio.run(_run())


def test_storage_duplicate_and_conflict_handling() -> None:
    async def _run() -> None:
        repo = FeedbackRepository()
        event = _sample_analyzed_event("evt-dup-1")

        # Simulate conflict=None (duplicate already exists) + conflicting original feedback
        exec_insert = MagicMock()
        exec_insert.scalar_one_or_none.return_value = None
        exec_select = MagicMock()
        exec_select.first.return_value = SimpleNamespace(
            customer_id="cust-p12",
            feedback="Different original text",
            source="mobile_app",
        )
        session = AsyncMock()
        session.execute = AsyncMock(side_effect=[exec_insert, exec_select])

        inserted = await repo.insert_analyzed_feedback(
            session,
            event,
            kafka_topic="analyzed-feedback",
            kafka_partition=0,
            kafka_offset=5,
        )
        assert inserted is False

    asyncio.run(_run())


def test_storage_temporary_db_unavailability_retries() -> None:
    async def _run() -> None:
        from sqlalchemy.exc import OperationalError

        calls = 0

        class FakeSessionCM:
            async def __aenter__(self):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise OperationalError("SELECT 1", {}, Exception("db down"))
                sess = AsyncMock()
                sess.commit = AsyncMock()
                sess.rollback = AsyncMock()
                return sess

            async def __aexit__(self, exc_type, exc, tb):
                return False

        repo = MagicMock()
        repo.insert_analyzed_feedback = AsyncMock(return_value=True)
        consumer = FeedbackStorageConsumer(
            repository=repo,
            session_factory=lambda: FakeSessionCM(),
            max_db_retries=2,
            db_retry_backoff_seconds=0.01,
            enable_metrics_server=False,
        )
        inserted = await consumer._persist_with_retries(
            _sample_analyzed_event("evt-retry-db"),
            kafka_topic="analyzed-feedback",
            kafka_partition=0,
            kafka_offset=1,
        )
        assert inserted is True
        assert calls == 2
        assert consumer.get_metrics().db_failures == 1

    asyncio.run(_run())


def test_consumer_lag_unknown_offsets_handling() -> None:
    monitor = ConsumerLagMonitor(groups=["ai-processing-group"])
    snap = monitor.get_snapshot()
    assert snap.stale is True
    assert snap.groups[0].total_lag is None
    assert snap.groups[0].has_unknown_offsets is True


def test_structured_logging_json_and_secret_redaction() -> None:
    raw = "Auth failed Authorization: Bearer abc.def.ghi key=gsk_supersecret123 postgresql+psycopg://u:my_pw@127.0.0.1:5432/db"
    redacted = sanitize_log_text(raw)
    assert "abc.def.ghi" not in redacted
    assert "gsk_supersecret123" not in redacted
    assert "my_pw" not in redacted

    formatter = StructuredFormatter("streamiq-test", log_format="json")
    record = logging.LogRecord(
        name="test.logger",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Processed event with key gsk_123456",
        args=(),
        exc_info=None,
    )
    record.event_id = "evt-json-1"
    parsed = json.loads(formatter.format(record))
    assert parsed["service"] == "streamiq-test"
    assert parsed["event_id"] == "evt-json-1"
    assert "gsk_123456" not in parsed["message"]


def test_prometheus_metrics_and_monitoring_endpoints(monkeypatch) -> None:
    payload, content_type = render_prometheus_metrics()
    assert b"streamiq_ai_processing_total" in payload
    assert "text/plain" in content_type

    # Avoid blocking on Kafka AdminClient inside sandboxed unit test
    monkeypatch.setattr(ConsumerLagMonitor, "start", lambda self: None)
    client = TestClient(app)
    m_resp = client.get("/metrics")
    assert m_resp.status_code == 200
    assert "streamiq_http_requests_total" in m_resp.text

    lag_resp = client.get("/api/v1/monitoring/consumer-lag")
    assert lag_resp.status_code == 200
    assert "groups" in lag_resp.json()

    svc_resp = client.get("/api/v1/monitoring/services")
    assert svc_resp.status_code == 200
    assert "prometheus_available" in svc_resp.json()
