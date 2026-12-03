"""Unit tests for StreamIQ FeedbackDataGenerator and feedback templates."""

from datetime import timezone
from unittest.mock import MagicMock
import uuid

import pytest

from streaming.data_generator import (
    FeedbackDataGenerator,
    GeneratorConfig,
    parse_args,
)
from streaming.feedback_templates import FEEDBACK_TEMPLATES, SUPPORTED_SOURCES
from streaming.producer import FeedbackProducer
from streaming.schemas import FeedbackEvent


class FakeClock:
    """Deterministic monotonic clock & sleep pair for fast unit tests."""

    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _make_mock_producer(fail_every: int | None = None) -> tuple[FeedbackProducer, MagicMock]:
    mock_kafka = MagicMock()
    mock_kafka.flush.return_value = 0
    mock_kafka.poll.return_value = 0
    call_idx = 0

    def fake_produce(*args, **kwargs):
        nonlocal call_idx
        call_idx += 1
        cb = kwargs["on_delivery"]
        if fail_every is not None and call_idx % fail_every == 0:
            cb("Simulated broker failure", None)
        else:
            msg = MagicMock()
            msg.topic.return_value = kwargs["topic"]
            msg.partition.return_value = 0
            msg.offset.return_value = call_idx - 1
            cb(None, msg)

    mock_kafka.produce.side_effect = fake_produce
    return FeedbackProducer(topic="raw-feedback", producer=mock_kafka), mock_kafka


def test_templates_count_and_sources() -> None:
    """Verify at least 60 synthetic templates and expected sources exist."""
    assert len(FEEDBACK_TEMPLATES) >= 60
    assert set(SUPPORTED_SOURCES) == {"website", "mobile_app", "email", "support_chat"}


def test_generate_event_fields_and_uniqueness() -> None:
    """Verify generated events have unique UUIDs, valid pool IDs, sources, and UTC timestamps."""
    producer, _ = _make_mock_producer()
    gen = FeedbackDataGenerator(
        config=GeneratorConfig(customer_pool_size=10, seed=42),
        producer=producer,
    )
    events = [gen.generate_event() for _ in range(25)]

    assert all(isinstance(e, FeedbackEvent) for e in events)
    assert len({e.event_id for e in events}) == 25
    for e in events:
        uuid.UUID(e.event_id)
        assert e.customer_id.startswith("cust-")
        assert 1 <= int(e.customer_id.split("-")[1]) <= 10
        assert e.source in SUPPORTED_SOURCES
        assert e.timestamp.tzinfo == timezone.utc
        assert e.feedback in FEEDBACK_TEMPLATES


def test_config_validation_rules() -> None:
    """Verify invalid intervals, ranges, counts, and burst mode without count fail."""
    with pytest.raises(ValueError):
        GeneratorConfig(interval=-1.0)
    with pytest.raises(ValueError):
        GeneratorConfig(mode="random", min_interval=3.0, max_interval=1.0)
    with pytest.raises(ValueError):
        GeneratorConfig(count=0)
    with pytest.raises(ValueError):
        GeneratorConfig(mode="burst", count=None)
    with pytest.raises(ValueError):
        GeneratorConfig(customer_pool_size=0)


def test_env_and_cli_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify CLI arguments override environment configuration defaults."""
    monkeypatch.setenv("GENERATOR_MODE", "random")
    monkeypatch.setenv("GENERATOR_INTERVAL_SECONDS", "5")
    monkeypatch.setenv("GENERATOR_MIN_INTERVAL_SECONDS", "1.0")
    monkeypatch.setenv("GENERATOR_MAX_INTERVAL_SECONDS", "4.0")
    monkeypatch.setenv("GENERATOR_CUSTOMER_POOL_SIZE", "50")

    from_env = parse_args([])
    assert from_env.mode == "random"
    assert from_env.interval == 5.0
    assert from_env.min_interval == 1.0
    assert from_env.max_interval == 4.0
    assert from_env.customer_pool_size == 50

    overridden = parse_args(["--mode", "fixed", "--interval", "0.5", "--count", "10"])
    assert overridden.mode == "fixed"
    assert overridden.interval == 0.5
    assert overridden.count == 10


def test_fixed_mode_finite_count_reuses_producer_and_tracks_metrics() -> None:
    """Verify finite fixed run reuses one producer, flushes once, and reports metrics."""
    clock = FakeClock()
    producer, mock_kafka = _make_mock_producer()
    gen = FeedbackDataGenerator(
        config=GeneratorConfig(mode="fixed", interval=1.5, count=4, seed=7),
        producer=producer,
        clock=clock.time,
        sleep=clock.sleep,
    )
    metrics = gen.run()

    assert mock_kafka.produce.call_count == 4
    # Single bounded flush at shutdown, not after every event
    mock_kafka.flush.assert_called_once_with(10.0)
    assert metrics.generated == 4
    assert metrics.delivered == 4
    assert metrics.failed == 0
    assert metrics.pending == 0
    assert metrics.elapsed_seconds == pytest.approx(4.5)
    assert metrics.avg_delivered_per_sec == pytest.approx(4 / 4.5)


def test_random_and_burst_modes() -> None:
    """Verify random intervals stay in range and burst mode emits without sleeping."""
    clock = FakeClock()
    producer, _ = _make_mock_producer()
    rand_gen = FeedbackDataGenerator(
        config=GeneratorConfig(mode="random", min_interval=0.5, max_interval=2.0, count=5, seed=1),
        producer=producer,
        clock=clock.time,
        sleep=clock.sleep,
    )
    rand_metrics = rand_gen.run()
    assert rand_metrics.generated == 5
    assert all(0.0 < s <= 0.5 for s in clock.sleeps)

    burst_clock = FakeClock()
    burst_producer, _ = _make_mock_producer()
    burst_gen = FeedbackDataGenerator(
        config=GeneratorConfig(mode="burst", count=10, seed=1),
        producer=burst_producer,
        clock=burst_clock.time,
        sleep=burst_clock.sleep,
    )
    burst_metrics = burst_gen.run()
    assert burst_metrics.generated == 10
    assert burst_metrics.delivered == 10
    assert burst_clock.sleeps == []


def test_graceful_shutdown_and_failed_delivery_metrics() -> None:
    """Verify Ctrl+C flushes cleanly and failed deliveries are counted accurately."""
    clock = FakeClock()
    producer, mock_kafka = _make_mock_producer(fail_every=2)
    gen = FeedbackDataGenerator(
        config=GeneratorConfig(mode="fixed", interval=1.0, count=None, seed=3),
        producer=producer,
        clock=clock.time,
        sleep=clock.sleep,
    )

    def interrupt_after_three(seconds: float) -> None:
        if gen.generated_count >= 3:
            raise KeyboardInterrupt()
        clock.sleep(seconds)

    gen._sleep = interrupt_after_three
    metrics = gen.run()

    mock_kafka.flush.assert_called_once_with(10.0)
    assert metrics.generated == 3
    assert metrics.delivered == 2
    assert metrics.failed == 1
    assert metrics.pending == 0
