"""Unit tests for StreamIQ schemas, FeedbackProducer, and FeedbackConsumer."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
import uuid

import pytest
from pydantic import ValidationError

from streaming.consumer import FeedbackConsumer
from streaming.producer import FeedbackProducer
from streaming.schemas import FeedbackEvent


def _make_mock_message(
    value: bytes | None,
    topic: str = "raw-feedback",
    partition: int = 0,
    offset: int = 5,
    error: MagicMock | None = None,
) -> MagicMock:
    msg = MagicMock()
    msg.value.return_value = value
    msg.topic.return_value = topic
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    msg.error.return_value = error
    return msg


def test_feedback_event_defaults_and_uuid() -> None:
    """Verify FeedbackEvent generates a valid UUID and UTC timestamp by default."""
    event = FeedbackEvent(
        customer_id="cust-100",
        feedback="Great onboarding flow!",
        source="website",
    )
    parsed_uuid = uuid.UUID(event.event_id)
    assert str(parsed_uuid) == event.event_id
    assert event.timestamp.tzinfo == timezone.utc


def test_feedback_event_phase3_channel_compatibility() -> None:
    """Verify Phase 3 CLI JSON payload using 'channel' deserializes cleanly."""
    phase3_json = (
        '{"event_id":"syn-001","customer_id":"cust-101","channel":"web",'
        '"feedback":"The real-time analytics export is fast and intuitive!",'
        '"timestamp":"2026-12-02T15:16:00Z"}'
    )
    event = FeedbackEvent.from_json_bytes(phase3_json)
    assert event.event_id == "syn-001"
    assert event.customer_id == "cust-101"
    assert event.source == "web"
    assert event.timestamp.tzinfo == timezone.utc


def test_feedback_event_validation_rejects_invalid_payloads() -> None:
    """Verify empty fields, missing fields, and naive timestamps are rejected."""
    with pytest.raises(ValidationError):
        FeedbackEvent(customer_id="   ", feedback="Valid", source="website")

    with pytest.raises(ValidationError):
        FeedbackEvent(customer_id="cust-1", feedback="", source="website")

    with pytest.raises(ValidationError):
        FeedbackEvent(
            customer_id="cust-1",
            feedback="Valid",
            source="website",
            timestamp=datetime(2026, 12, 2, 12, 0, 0),
        )


def test_feedback_event_json_round_trip() -> None:
    """Verify UTF-8 JSON serialization and deserialization preserve all fields."""
    tz_plus_2 = timezone(timedelta(hours=2))
    original = FeedbackEvent(
        customer_id="cust-200",
        feedback="Fast support response!",
        source="support_chat",
        timestamp=datetime(2026, 12, 2, 14, 0, 0, tzinfo=tz_plus_2),
    )
    raw_bytes = original.to_json_bytes()
    assert isinstance(raw_bytes, bytes)

    restored = FeedbackEvent.from_json_bytes(raw_bytes)
    assert restored.event_id == original.event_id
    assert restored.customer_id == "cust-200"
    assert restored.feedback == "Fast support response!"
    assert restored.source == "support_chat"
    assert restored.timestamp == datetime(2026, 12, 2, 12, 0, 0, tzinfo=timezone.utc)


def test_producer_publish_key_payload_and_delivery_success() -> None:
    """Verify producer sends customer_id key, JSON payload, and tracks delivery."""
    mock_kafka_producer = MagicMock()
    mock_kafka_producer.flush.return_value = 0

    def trigger_callback(*args, **kwargs):
        callback = kwargs["on_delivery"]
        msg = _make_mock_message(value=kwargs["value"], topic=kwargs["topic"], partition=2, offset=10)
        callback(None, msg)

    mock_kafka_producer.produce.side_effect = trigger_callback

    producer = FeedbackProducer(topic="raw-feedback", producer=mock_kafka_producer)
    event = FeedbackEvent(customer_id="cust-301", feedback="Love the UI", source="mobile_app")
    producer.publish(event)
    producer.close()

    mock_kafka_producer.produce.assert_called_once()
    call_kwargs = mock_kafka_producer.produce.call_args.kwargs
    assert call_kwargs["topic"] == "raw-feedback"
    assert call_kwargs["key"] == b"cust-301"
    assert FeedbackEvent.from_json_bytes(call_kwargs["value"]).event_id == event.event_id
    mock_kafka_producer.poll.assert_called()
    assert producer.delivered_count == 1
    assert producer.failed_deliveries == []


def test_producer_delivery_failure_raises_on_close() -> None:
    """Verify delivery failures are recorded and reported accurately on close."""
    mock_kafka_producer = MagicMock()
    mock_kafka_producer.flush.return_value = 0

    def trigger_failure(*args, **kwargs):
        callback = kwargs["on_delivery"]
        callback("Broker transport failure", None)

    mock_kafka_producer.produce.side_effect = trigger_failure

    producer = FeedbackProducer(topic="raw-feedback", producer=mock_kafka_producer)
    event = FeedbackEvent(customer_id="cust-302", feedback="Timeout error", source="email")
    producer.publish(event)

    assert producer.delivered_count == 0
    assert len(producer.failed_deliveries) == 1
    with pytest.raises(RuntimeError, match="failed_deliveries=1"):
        producer.close()


def test_consumer_processes_and_commits_offset_on_success() -> None:
    """Verify consumer validates event, calls process_event, and commits offset."""
    event = FeedbackEvent(customer_id="cust-401", feedback="Smooth checkout", source="website")
    mock_msg = _make_mock_message(value=event.to_json_bytes(), partition=1, offset=7)

    mock_kafka_consumer = MagicMock()
    mock_kafka_consumer.poll.return_value = mock_msg

    consumer = FeedbackConsumer(topic="raw-feedback", consumer=mock_kafka_consumer)
    processed = consumer.poll_once(timeout=0.1)

    assert processed is True
    assert consumer.processed_count == 1
    mock_kafka_consumer.subscribe.assert_called_once_with(["raw-feedback"])
    mock_kafka_consumer.commit.assert_called_once_with(message=mock_msg, asynchronous=False)


def test_consumer_does_not_commit_when_processing_fails() -> None:
    """Verify offset is NOT committed if payload is invalid or processing fails."""
    # Case 1: Invalid JSON payload
    bad_msg = _make_mock_message(value=b"{not-valid-json", partition=0, offset=3)
    mock_kafka_consumer = MagicMock()
    mock_kafka_consumer.poll.return_value = bad_msg

    consumer = FeedbackConsumer(topic="raw-feedback", consumer=mock_kafka_consumer)
    with pytest.raises(ValidationError):
        consumer.poll_once(timeout=0.1)
    mock_kafka_consumer.commit.assert_not_called()

    # Case 2: Valid payload but process_event raises an exception
    valid_event = FeedbackEvent(customer_id="cust-402", feedback="Bug report", source="email")
    valid_msg = _make_mock_message(value=valid_event.to_json_bytes(), partition=0, offset=4)
    mock_kafka_consumer.poll.return_value = valid_msg

    consumer.process_event = MagicMock(side_effect=RuntimeError("Downstream error"))
    with pytest.raises(RuntimeError, match="Downstream error"):
        consumer.poll_once(timeout=0.1)
    mock_kafka_consumer.commit.assert_not_called()


def test_consumer_graceful_cleanup_on_keyboard_interrupt() -> None:
    """Verify consumer closes cleanly in finally block on Ctrl+C."""
    mock_kafka_consumer = MagicMock()
    mock_kafka_consumer.poll.side_effect = KeyboardInterrupt()

    consumer = FeedbackConsumer(topic="raw-feedback", consumer=mock_kafka_consumer)
    consumer.run(poll_timeout=0.1)

    mock_kafka_consumer.close.assert_called_once()
