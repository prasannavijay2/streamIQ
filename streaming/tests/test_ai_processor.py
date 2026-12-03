"""Unit tests for AIStreamProcessor, SlidingWindowRateLimiter, and DeadLetterHandler."""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

from confluent_kafka import TopicPartition
import pytest

from backend.app.core.exceptions import (
    AIConfigurationError,
    AIInvalidOutputError,
    AIRateLimitError,
)
from backend.app.services.ai_service import AIService
from streaming.ai_processor import AIStreamProcessor
from streaming.dlq_handler import DeadLetterHandler
from streaming.rate_limiter import SlidingWindowRateLimiter
from streaming.schemas import (
    AIAnalysis,
    AnalyzedFeedbackEvent,
    FeedbackEvent,
)


def _sample_analysis() -> AIAnalysis:
    return AIAnalysis(
        sentiment="positive",
        category="product_feedback",
        priority="low",
        emotion="happy",
        summary="Customer praised the dashboard speed.",
        recommended_action="Share feedback with product team.",
        department="product",
        requires_escalation=False,
        keywords=["dashboard", "speed"],
    )


def _sample_analyzed(event: FeedbackEvent) -> AnalyzedFeedbackEvent:
    return AnalyzedFeedbackEvent(
        event_id=event.event_id,
        customer_id=event.customer_id,
        feedback=event.feedback,
        source=event.source,
        event_timestamp=event.timestamp,
        analysis=_sample_analysis(),
        analysis_timestamp=datetime.now(timezone.utc),
        model_name="openai/gpt-oss-20b",
        processing_latency_ms=42.5,
        prompt_version="v1.0",
        input_tokens=100,
        output_tokens=30,
        total_tokens=130,
    )


def _make_mock_producer(fail: bool = False) -> MagicMock:
    prod = MagicMock()
    prod.flush.return_value = 0

    def fake_produce(*args, **kwargs):
        cb = kwargs["on_delivery"]
        if fail:
            cb("Simulated Kafka publish failure", None)
        else:
            msg = MagicMock()
            msg.topic.return_value = kwargs["topic"]
            msg.partition.return_value = 0
            msg.offset.return_value = 99
            cb(None, msg)

    prod.produce.side_effect = fake_produce
    return prod


def _make_mock_consumer(messages: list[tuple[bytes | None, int, int]]) -> MagicMock:
    consumer = MagicMock()
    queue_msgs = []
    for raw_val, part, off in messages:
        m = MagicMock()
        m.topic.return_value = "raw-feedback"
        m.partition.return_value = part
        m.offset.return_value = off
        m.value.return_value = raw_val
        m.error.return_value = None
        queue_msgs.append(m)

    def fake_subscribe(topics, on_assign=None, on_revoke=None):
        if on_assign:
            on_assign(consumer, [TopicPartition("raw-feedback", p) for p in (0, 1, 2)])

    def fake_poll(_timeout=0.1):
        if queue_msgs:
            return queue_msgs.pop(0)
        return None

    consumer.subscribe.side_effect = fake_subscribe
    consumer.poll.side_effect = fake_poll
    consumer.committed.return_value = [TopicPartition("raw-feedback", 0, 1)]
    consumer.get_watermark_offsets.return_value = (0, 1)
    return consumer


def test_valid_event_enrichment_publication_and_commit() -> None:
    """Verify valid event is analyzed via AIService, published, and offset committed."""
    event = FeedbackEvent(customer_id="cust-1", feedback="Great speed!", source="website")
    consumer = _make_mock_consumer([(event.to_json_bytes(), 0, 10)])
    out_prod = _make_mock_producer()
    dlq_handler = DeadLetterHandler(producer=_make_mock_producer())

    mock_groq = MagicMock()
    mock_groq.get_metrics.return_value = MagicMock(retry_count=0, rate_limit_errors=0)
    mock_ai = MagicMock(spec=AIService)
    mock_ai.analyze_event = AsyncMock(return_value=_sample_analyzed(event))

    proc = AIStreamProcessor(
        max_events=1,
        consumer=consumer,
        output_producer=out_prod,
        dlq_handler=dlq_handler,
        groq_service=mock_groq,
        ai_service=mock_ai,
    )
    metrics = proc.run()

    mock_ai.analyze_event.assert_awaited_once()
    out_prod.produce.assert_called_once()
    assert out_prod.produce.call_args.kwargs["topic"] == "analyzed-feedback"
    assert out_prod.produce.call_args.kwargs["key"] == b"cust-1"
    published = AnalyzedFeedbackEvent.model_validate_json(
        out_prod.produce.call_args.kwargs["value"].decode("utf-8")
    )
    assert published.event_id == event.event_id
    consumer.pause.assert_called_with([TopicPartition("raw-feedback", 0)])
    consumer.commit.assert_called_once_with(
        offsets=[TopicPartition("raw-feedback", 0, 11)], asynchronous=False
    )
    assert metrics.committed_source_events == 1
    assert metrics.successfully_analyzed_events == 1
    assert metrics.successfully_published_events == 1
    assert metrics.input_tokens == 100
    assert metrics.output_tokens == 30


def test_no_commit_when_output_publication_fails() -> None:
    """Verify source offset is NOT committed if analyzed-feedback publish fails."""
    event = FeedbackEvent(customer_id="cust-2", feedback="Good UI", source="email")
    consumer = _make_mock_consumer([(event.to_json_bytes(), 1, 5)])
    out_prod = _make_mock_producer(fail=True)

    mock_groq = MagicMock()
    mock_groq.get_metrics.return_value = MagicMock(retry_count=0, rate_limit_errors=0)
    mock_ai = MagicMock(spec=AIService)
    mock_ai.analyze_event = AsyncMock(return_value=_sample_analyzed(event))

    proc = AIStreamProcessor(
        max_events=1,
        consumer=consumer,
        output_producer=out_prod,
        dlq_handler=DeadLetterHandler(producer=_make_mock_producer()),
        groq_service=mock_groq,
        ai_service=mock_ai,
    )
    with pytest.raises(RuntimeError, match="Output delivery failed"):
        proc.run()

    consumer.commit.assert_not_called()


def test_no_commit_on_temporary_or_config_ai_failure() -> None:
    """Verify temporary rate-limit pauses without committing/DLQ and fatal config raises."""
    event = FeedbackEvent(customer_id="cust-3", feedback="App lag", source="mobile_app")

    # Temporary rate limit: pauses partition & preserves uncommitted offset without DLQ
    consumer = _make_mock_consumer([(event.to_json_bytes(), 0, 2)])
    dlq_prod = _make_mock_producer()
    mock_groq = MagicMock()
    mock_groq.get_metrics.return_value = MagicMock(retry_count=1, rate_limit_errors=1)
    mock_ai = MagicMock(spec=AIService)
    mock_ai.analyze_event = AsyncMock(side_effect=AIRateLimitError())

    proc = AIStreamProcessor(
        max_events=1,
        consumer=consumer,
        output_producer=_make_mock_producer(),
        dlq_handler=DeadLetterHandler(producer=dlq_prod),
        groq_service=mock_groq,
        ai_service=mock_ai,
        enable_metrics_server=False,
    )
    proc.run()
    consumer.commit.assert_not_called()
    consumer.seek.assert_called_once()
    dlq_prod.produce.assert_not_called()

    # Fatal configuration error: stops worker with RuntimeError without committing/DLQ
    consumer2 = _make_mock_consumer([(event.to_json_bytes(), 0, 2)])
    dlq_prod2 = _make_mock_producer()
    mock_ai2 = MagicMock(spec=AIService)
    mock_ai2.analyze_event = AsyncMock(side_effect=AIConfigurationError())
    proc2 = AIStreamProcessor(
        max_events=1,
        consumer=consumer2,
        output_producer=_make_mock_producer(),
        dlq_handler=DeadLetterHandler(producer=dlq_prod2),
        groq_service=mock_groq,
        ai_service=mock_ai2,
        enable_metrics_server=False,
    )
    with pytest.raises(RuntimeError):
        proc2.run()
    consumer2.commit.assert_not_called()
    dlq_prod2.produce.assert_not_called()


def test_permanent_failure_publishes_dlq_and_commits_only_on_dlq_success() -> None:
    """Verify invalid payload routes to feedback-dlq and commits only if DLQ succeeds."""
    bad_payload = b'{"event_id":"bad-1","customer_id":""}'
    consumer_ok = _make_mock_consumer([(bad_payload, 2, 7)])
    dlq_prod_ok = _make_mock_producer(fail=False)
    mock_groq = MagicMock()
    mock_groq.get_metrics.return_value = MagicMock(retry_count=0, rate_limit_errors=0)
    mock_ai = MagicMock(spec=AIService)

    proc_ok = AIStreamProcessor(
        max_events=1,
        consumer=consumer_ok,
        output_producer=_make_mock_producer(),
        dlq_handler=DeadLetterHandler(producer=dlq_prod_ok),
        groq_service=mock_groq,
        ai_service=mock_ai,
    )
    metrics_ok = proc_ok.run()
    dlq_prod_ok.produce.assert_called_once()
    consumer_ok.commit.assert_called_once_with(
        offsets=[TopicPartition("raw-feedback", 2, 8)], asynchronous=False
    )
    assert metrics_ok.dead_letter_events == 1

    # Now fail DLQ publish -> must NOT commit source offset
    consumer_fail = _make_mock_consumer([(bad_payload, 2, 8)])
    dlq_prod_fail = _make_mock_producer(fail=True)
    proc_fail = AIStreamProcessor(
        max_events=1,
        consumer=consumer_fail,
        output_producer=_make_mock_producer(),
        dlq_handler=DeadLetterHandler(producer=dlq_prod_fail),
        groq_service=mock_groq,
        ai_service=mock_ai,
    )
    with pytest.raises(RuntimeError):
        proc_fail.run()
    consumer_fail.commit.assert_not_called()


def test_partition_revocation_skips_commit() -> None:
    """Verify offsets are never committed for partitions no longer owned."""
    event = FeedbackEvent(customer_id="cust-4", feedback="Support helped", source="support_chat")
    consumer = _make_mock_consumer([(event.to_json_bytes(), 1, 3)])
    mock_groq = MagicMock()
    mock_groq.get_metrics.return_value = MagicMock(retry_count=0, rate_limit_errors=0)
    mock_ai = MagicMock(spec=AIService)

    proc = AIStreamProcessor(
        max_events=1,
        consumer=consumer,
        output_producer=_make_mock_producer(),
        dlq_handler=DeadLetterHandler(producer=_make_mock_producer()),
        groq_service=mock_groq,
        ai_service=mock_ai,
    )

    async def revoke_during_ai(_ev):
        proc._on_revoke(consumer, [TopicPartition("raw-feedback", 1)])
        return _sample_analyzed(_ev)

    mock_ai.analyze_event = AsyncMock(side_effect=revoke_during_ai)
    metrics = proc.run()
    consumer.commit.assert_not_called()
    assert metrics.committed_source_events == 0


def test_finite_event_budget_stops_at_max_events() -> None:
    """Verify finite-event budget processes exactly max_events even when more exist."""
    events = [
        FeedbackEvent(customer_id=f"c-{i}", feedback=f"msg-{i}", source="website")
        for i in range(4)
    ]
    consumer = _make_mock_consumer([(e.to_json_bytes(), i % 3, i) for i, e in enumerate(events)])
    mock_groq = MagicMock()
    mock_groq.get_metrics.return_value = MagicMock(retry_count=0, rate_limit_errors=0)
    mock_ai = MagicMock(spec=AIService)
    mock_ai.analyze_event = AsyncMock(side_effect=lambda e: _sample_analyzed(e))

    proc = AIStreamProcessor(
        max_events=2,
        consumer=consumer,
        output_producer=_make_mock_producer(),
        dlq_handler=DeadLetterHandler(producer=_make_mock_producer()),
        groq_service=mock_groq,
        ai_service=mock_ai,
    )
    metrics = proc.run()
    assert metrics.total_events_received == 2
    assert metrics.committed_source_events == 2


def test_rate_limiter_sliding_window_and_retry_after() -> None:
    """Verify SlidingWindowRateLimiter enforces RPM and Retry-After without busy-waiting."""
    now = 10.0
    sleeps: list[float] = []

    def fake_clock() -> float:
        return now

    async def fake_sleep(sec: float) -> None:
        nonlocal now
        sleeps.append(sec)
        now += sec

    async def _run() -> None:
        limiter = SlidingWindowRateLimiter(
            max_requests_per_minute=2,
            max_concurrent=2,
            window_seconds=60.0,
            clock=fake_clock,
            sleep=fake_sleep,
        )
        await limiter.acquire_slot()
        await limiter.acquire_slot()
        # 3rd acquisition must wait ~60s until window slides
        await limiter.acquire_slot()
        assert sleeps == [60.0]

        limiter.notify_retry_after(5.0)
        await limiter.acquire_slot()
        assert sleeps[-1] == 5.0

    asyncio.run(_run())
