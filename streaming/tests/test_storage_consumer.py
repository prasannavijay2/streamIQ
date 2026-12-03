"""Unit tests for FeedbackStorageConsumer and AnalyzedFeedbackEvent DB mapping."""

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

from confluent_kafka import TopicPartition
import pytest
from sqlalchemy.exc import OperationalError

from backend.app.db.repository import FeedbackRepository, map_event_to_row_values
from streaming.dlq_handler import DeadLetterHandler
from streaming.schemas import AIAnalysis, AnalyzedFeedbackEvent
from streaming.storage_consumer import FeedbackStorageConsumer


def _sample_analyzed(event_id: str = "evt-store-1") -> AnalyzedFeedbackEvent:
    return AnalyzedFeedbackEvent(
        event_id=event_id,
        customer_id="cust-501",
        feedback="Checkout was fast and smooth.",
        source="website",
        event_timestamp=datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc),
        analysis=AIAnalysis(
            sentiment="positive",
            category="product_feedback",
            priority="low",
            emotion="happy",
            summary="Customer praised checkout speed.",
            recommended_action="Share feedback with checkout team.",
            department="product",
            requires_escalation=False,
            keywords=["checkout", "fast"],
        ),
        analysis_timestamp=datetime(2026, 12, 2, 12, 0, 1, tzinfo=timezone.utc),
        model_name="openai/gpt-oss-20b",
        processing_latency_ms=320.5,
        prompt_version="v1.0",
        input_tokens=150,
        output_tokens=40,
        total_tokens=190,
    )


def _make_mock_consumer(messages: list[tuple[bytes | None, int, int]]) -> MagicMock:
    consumer = MagicMock()
    queue = []
    for raw_val, part, off in messages:
        m = MagicMock()
        m.topic.return_value = "analyzed-feedback"
        m.partition.return_value = part
        m.offset.return_value = off
        m.value.return_value = raw_val
        m.error.return_value = None
        queue.append(m)

    def fake_subscribe(topics, on_assign=None, on_revoke=None):
        if on_assign:
            on_assign(consumer, [TopicPartition("analyzed-feedback", 0)])

    consumer.subscribe.side_effect = fake_subscribe
    consumer.poll.side_effect = lambda _t=0.5: queue.pop(0) if queue else None
    consumer.committed.return_value = [TopicPartition("analyzed-feedback", 0, 1)]
    consumer.get_watermark_offsets.return_value = (0, 1)
    return consumer


def _make_mock_session_factory():
    session = MagicMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()

    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=session)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return (lambda: ctx), session


def test_map_event_to_row_values() -> None:
    """Verify AnalyzedFeedbackEvent maps accurately to analyzed_feedback columns."""
    ev = _sample_analyzed("syn-001")
    row = map_event_to_row_values(
        ev, kafka_topic="analyzed-feedback", kafka_partition=1, kafka_offset=42
    )
    assert row["event_id"] == "syn-001"
    assert row["sentiment"] == "positive"
    assert row["keywords"] == ["checkout", "fast"]
    assert row["kafka_topic"] == "analyzed-feedback"
    assert row["kafka_partition"] == 1
    assert row["kafka_offset"] == 42


def test_storage_consumer_commits_db_before_kafka_and_handles_duplicates() -> None:
    """Verify DB commit precedes Kafka commit and duplicates are treated as persisted."""
    ev1 = _sample_analyzed("evt-1")
    ev2 = _sample_analyzed("evt-1")
    consumer = _make_mock_consumer(
        [
            (ev1.model_dump_json().encode("utf-8"), 0, 10),
            (ev2.model_dump_json().encode("utf-8"), 0, 11),
        ]
    )
    factory, session = _make_mock_session_factory()
    repo = MagicMock(spec=FeedbackRepository)
    repo.insert_analyzed_feedback = AsyncMock(side_effect=[True, False])

    order: list[str] = []
    session.commit.side_effect = lambda: order.append("db_commit")
    consumer.commit.side_effect = lambda **kw: order.append("kafka_commit")

    sc = FeedbackStorageConsumer(
        max_events=2,
        consumer=consumer,
        repository=repo,
        session_factory=factory,
        dlq_handler=MagicMock(spec=DeadLetterHandler),
    )
    metrics = sc.run()

    assert order == ["db_commit", "kafka_commit", "db_commit", "kafka_commit"]
    assert metrics.records_inserted == 1
    assert metrics.duplicates_skipped == 1
    assert metrics.offsets_committed == 2


def test_storage_consumer_rollback_and_no_kafka_commit_on_db_outage() -> None:
    """Verify DB outage retries boundedly, rolls back, and never commits Kafka offset."""
    ev = _sample_analyzed("evt-outage")
    consumer = _make_mock_consumer([(ev.model_dump_json().encode("utf-8"), 0, 5)])
    factory, session = _make_mock_session_factory()
    repo = MagicMock(spec=FeedbackRepository)
    repo.insert_analyzed_feedback = AsyncMock(
        side_effect=OperationalError("stmt", {}, Exception("Connection refused"))
    )
    dlq = MagicMock(spec=DeadLetterHandler)

    sc = FeedbackStorageConsumer(
        max_events=1,
        max_db_retries=1,
        db_retry_backoff_seconds=0.01,
        consumer=consumer,
        repository=repo,
        session_factory=factory,
        dlq_handler=dlq,
    )
    with pytest.raises(RuntimeError, match="Database persistence failed"):
        sc.run()

    assert session.rollback.await_count == 2
    consumer.commit.assert_not_called()
    dlq.publish_dlq.assert_not_called()
    consumer.close.assert_called_once()


def test_storage_consumer_routes_malformed_event_to_dlq_and_commits() -> None:
    """Verify malformed analyzed event routes to feedback-dlq with storage_validation."""
    consumer = _make_mock_consumer([(b'{"event_id":"bad-stored"}', 0, 9)])
    factory, _ = _make_mock_session_factory()
    dlq = MagicMock(spec=DeadLetterHandler)

    sc = FeedbackStorageConsumer(
        max_events=1,
        consumer=consumer,
        repository=MagicMock(spec=FeedbackRepository),
        session_factory=factory,
        dlq_handler=dlq,
    )
    metrics = sc.run()

    dlq.publish_dlq.assert_called_once()
    assert dlq.publish_dlq.call_args.kwargs["failure_stage"] == "storage_validation"
    consumer.commit.assert_called_once()
    assert metrics.dlq_events == 1
