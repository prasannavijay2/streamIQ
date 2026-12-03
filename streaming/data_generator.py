"""Continuous synthetic customer feedback generator for StreamIQ."""

import argparse
from dataclasses import dataclass
import logging
import random
import sys
import time
from typing import Callable

from streaming.feedback_templates import FEEDBACK_TEMPLATES, SUPPORTED_SOURCES
from streaming.kafka_config import get_generator_defaults
from streaming.producer import FeedbackProducer
from streaming.schemas import FeedbackEvent

LOG_FORMAT = "%(asctime)s | %(levelname)s | streamiq-generator | %(name)s | %(message)s"
logger = logging.getLogger(__name__)

VALID_MODES = ("fixed", "random", "burst")
STATS_INTERVAL_SECONDS = 10.0


def configure_logging(level: int = logging.INFO) -> None:
    """Configure standard logging with timestamps, levels, and service name."""
    logging.basicConfig(level=level, format=LOG_FORMAT)


@dataclass(frozen=True)
class GeneratorConfig:
    """Validated configuration for FeedbackDataGenerator."""

    mode: str = "fixed"
    interval: float = 2.0
    min_interval: float = 0.5
    max_interval: float = 3.0
    count: int | None = None
    customer_pool_size: int = 100
    seed: int | None = None

    def __post_init__(self) -> None:
        if self.mode not in VALID_MODES:
            raise ValueError(f"Unsupported mode '{self.mode}'. Expected one of {VALID_MODES}.")
        if self.interval < 0:
            raise ValueError("interval must be non-negative.")
        if self.min_interval < 0 or self.max_interval < 0:
            raise ValueError("min_interval and max_interval must be non-negative.")
        if self.min_interval > self.max_interval:
            raise ValueError("min_interval cannot exceed max_interval.")
        if self.count is not None and self.count <= 0:
            raise ValueError("count must be a positive integer.")
        if self.mode == "burst" and self.count is None:
            raise ValueError("burst mode requires a finite --count value.")
        if self.customer_pool_size <= 0:
            raise ValueError("customer_pool_size must be a positive integer.")


@dataclass(frozen=True)
class StreamingMetrics:
    """Snapshot of generator and broker-confirmed Kafka delivery metrics."""

    generated: int
    delivered: int
    failed: int
    pending: int
    elapsed_seconds: float
    avg_delivered_per_sec: float


class FeedbackDataGenerator:
    """Generates and publishes synthetic customer feedback events to Kafka."""

    def __init__(
        self,
        config: GeneratorConfig | None = None,
        producer: FeedbackProducer | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config or GeneratorConfig()
        self.producer = producer or FeedbackProducer()
        self._clock = clock
        self._sleep = sleep
        self._rng = random.Random(self.config.seed)
        self._customer_pool = tuple(
            f"cust-{idx:04d}" for idx in range(1, self.config.customer_pool_size + 1)
        )
        self.generated_count = 0
        self._start_time: float | None = None

    def generate_event(self) -> FeedbackEvent:
        """Create a single validated synthetic FeedbackEvent."""
        return FeedbackEvent(
            customer_id=self._rng.choice(self._customer_pool),
            source=self._rng.choice(SUPPORTED_SOURCES),
            feedback=self._rng.choice(FEEDBACK_TEMPLATES),
        )

    def next_interval(self) -> float:
        """Compute the delay in seconds before the next event."""
        if self.config.mode == "burst":
            return 0.0
        if self.config.mode == "random":
            return self._rng.uniform(self.config.min_interval, self.config.max_interval)
        return self.config.interval

    def get_metrics(self) -> StreamingMetrics:
        """Return current metrics distinguishing queued vs. broker-confirmed events."""
        now = self._clock()
        elapsed = max(0.0, now - self._start_time) if self._start_time is not None else 0.0
        delivered = self.producer.delivered_count
        failed = len(self.producer.failed_deliveries)
        pending = max(0, self.generated_count - delivered - failed)
        rate = delivered / elapsed if elapsed > 0 else 0.0
        return StreamingMetrics(
            generated=self.generated_count,
            delivered=delivered,
            failed=failed,
            pending=pending,
            elapsed_seconds=elapsed,
            avg_delivered_per_sec=rate,
        )

    def _log_metrics(self, label: str = "Streaming stats") -> None:
        m = self.get_metrics()
        logger.info(
            "%s | generated=%d delivered=%d failed=%d pending=%d elapsed=%.2fs avg_rate=%.2f events/s",
            label,
            m.generated,
            m.delivered,
            m.failed,
            m.pending,
            m.elapsed_seconds,
            m.avg_delivered_per_sec,
        )

    def _wait_for_next(self, delay: float, last_stats_time: float) -> float:
        """Wait until the next scheduled emission while servicing callbacks and stats."""
        if delay <= 0:
            self.producer.poll(0)
            return last_stats_time

        deadline = self._clock() + delay
        while True:
            now = self._clock()
            if now - last_stats_time >= STATS_INTERVAL_SECONDS:
                self._log_metrics("Periodic stats")
                last_stats_time = now

            remaining = deadline - now
            if remaining <= 0:
                break

            self._sleep(min(remaining, 0.5))
            self.producer.poll(0)
        return last_stats_time

    def run(self) -> StreamingMetrics:
        """Run the generator loop until count is reached or Ctrl+C is pressed."""
        self._start_time = self._clock()
        last_stats_time = self._start_time

        interval_desc = (
            f"{self.config.interval}s"
            if self.config.mode == "fixed"
            else f"{self.config.min_interval}s..{self.config.max_interval}s"
            if self.config.mode == "random"
            else "0s (burst)"
        )
        logger.info(
            "Starting FeedbackDataGenerator mode=%s interval=%s count=%s pool_size=%d topic=%s",
            self.config.mode,
            interval_desc,
            self.config.count if self.config.count is not None else "continuous",
            self.config.customer_pool_size,
            self.producer.topic,
        )

        try:
            while self.config.count is None or self.generated_count < self.config.count:
                event = self.generate_event()
                self.generated_count += 1
                logger.info(
                    "Generated event_id=%s customer_id=%s source=%s (#%d)",
                    event.event_id,
                    event.customer_id,
                    event.source,
                    self.generated_count,
                )
                self.producer.publish(event)
                self.producer.poll(0)

                now = self._clock()
                if now - last_stats_time >= STATS_INTERVAL_SECONDS:
                    self._log_metrics("Periodic stats")
                    last_stats_time = now

                if self.config.count is not None and self.generated_count >= self.config.count:
                    break

                delay = self.next_interval()
                last_stats_time = self._wait_for_next(delay, last_stats_time)
        except KeyboardInterrupt:
            logger.info("Shutdown requested via Ctrl+C; flushing remaining events...")
        finally:
            remaining = self.producer.flush(timeout=10.0)
            if remaining > 0:
                logger.warning(
                    "Shutdown flush completed with %d undelivered message(s) still in queue.",
                    remaining,
                )
            self._log_metrics("Final summary")

        return self.get_metrics()


def parse_args(argv: list[str] | None = None) -> GeneratorConfig:
    """Parse CLI arguments with environment variables as defaults."""
    defaults = get_generator_defaults()
    parser = argparse.ArgumentParser(
        description="Continuously generate synthetic customer feedback events to Kafka.",
    )
    parser.add_argument(
        "--mode",
        choices=VALID_MODES,
        default=defaults["mode"],
        help=f"Generation mode (default: {defaults['mode']}).",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=defaults["interval"],
        help=f"Fixed interval in seconds (default: {defaults['interval']}).",
    )
    parser.add_argument(
        "--min-interval",
        type=float,
        default=defaults["min_interval"],
        help=f"Minimum random interval in seconds (default: {defaults['min_interval']}).",
    )
    parser.add_argument(
        "--max-interval",
        type=float,
        default=defaults["max_interval"],
        help=f"Maximum random interval in seconds (default: {defaults['max_interval']}).",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=None,
        help="Finite number of events to generate (omit for continuous mode).",
    )
    parser.add_argument(
        "--customer-pool-size",
        type=int,
        default=defaults["customer_pool_size"],
        help=f"Synthetic customer pool size (default: {defaults['customer_pool_size']}).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for reproducible generation.",
    )

    args = parser.parse_args(argv)
    try:
        return GeneratorConfig(
            mode=args.mode,
            interval=args.interval,
            min_interval=args.min_interval,
            max_interval=args.max_interval,
            count=args.count,
            customer_pool_size=args.customer_pool_size,
            seed=args.seed,
        )
    except ValueError as exc:
        parser.error(str(exc))


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for the continuous synthetic feedback generator."""
    configure_logging()
    config = parse_args(argv)
    generator = FeedbackDataGenerator(config=config)
    metrics = generator.run()
    return 1 if metrics.failed > 0 or metrics.pending > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
