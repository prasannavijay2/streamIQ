"""Reusable Apache Kafka producer for StreamIQ raw customer feedback events."""

import argparse
from functools import partial
import logging
import sys
from typing import Any, Callable

from confluent_kafka import Producer

from streaming.kafka_config import get_producer_config, get_raw_topic
from streaming.schemas import FeedbackEvent

LOG_FORMAT = "%(asctime)s | %(levelname)s | streamiq-producer | %(name)s | %(message)s"
logger = logging.getLogger(__name__)


def configure_logging(level: int = logging.INFO) -> None:
    """Configure standard logging with timestamps, levels, and service name."""
    logging.basicConfig(level=level, format=LOG_FORMAT)


class FeedbackProducer:
    """Publishes validated FeedbackEvent messages to Apache Kafka."""

    def __init__(
        self,
        topic: str | None = None,
        config: dict[str, Any] | None = None,
        producer: Producer | None = None,
    ) -> None:
        self.topic = topic or get_raw_topic()
        self._config = config or get_producer_config()
        self._producer = producer or Producer(self._config)
        self.delivered_count = 0
        self.failed_deliveries: list[tuple[str, str]] = []

    def _delivery_callback(
        self,
        err: Any,
        msg: Any,
        event_id: str,
    ) -> None:
        """Handle Kafka delivery report callback for a produced message."""
        if err is not None:
            self.failed_deliveries.append((event_id, str(err)))
            logger.error(
                "Delivery failed for event_id=%s: %s",
                event_id,
                err,
            )
            return

        self.delivered_count += 1
        logger.info(
            "Delivered event_id=%s topic=%s partition=%s offset=%s",
            event_id,
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )

    def publish(
        self,
        event: FeedbackEvent,
        max_queue_retries: int = 3,
        on_delivery: Callable[[Any, Any], None] | None = None,
        headers: dict[str, str] | list[tuple[str, str | bytes]] | None = None,
    ) -> None:
        """Validate, serialize, and enqueue a FeedbackEvent for Kafka delivery."""
        if not isinstance(event, FeedbackEvent):
            raise TypeError("event must be a FeedbackEvent instance")

        key_bytes = event.customer_id.encode("utf-8")
        value_bytes = event.to_json_bytes()

        def _combined_callback(err: Any, msg: Any) -> None:
            self._delivery_callback(err, msg, event_id=event.event_id)
            if on_delivery is not None:
                on_delivery(err, msg)

        callback = (
            _combined_callback
            if on_delivery is not None
            else partial(self._delivery_callback, event_id=event.event_id)
        )

        for attempt in range(max_queue_retries + 1):
            try:
                produce_kwargs: dict[str, Any] = {
                    "topic": self.topic,
                    "key": key_bytes,
                    "value": value_bytes,
                    "on_delivery": callback,
                }
                if headers is not None:
                    produce_kwargs["headers"] = headers
                self._producer.produce(**produce_kwargs)
                self._producer.poll(0)
                return
            except BufferError:
                if attempt >= max_queue_retries:
                    logger.error(
                        "Producer local queue full after %d retries for event_id=%s",
                        max_queue_retries,
                        event.event_id,
                    )
                    raise
                logger.warning(
                    "Producer queue full for event_id=%s; polling to drain (attempt %d/%d)",
                    event.event_id,
                    attempt + 1,
                    max_queue_retries,
                )
                self._producer.poll(0.5)

    def poll(self, timeout: float = 0.0) -> int:
        """Serve delivery callbacks from the underlying Kafka producer."""
        return self._producer.poll(timeout)

    def flush(self, timeout: float = 10.0) -> int:
        """Flush buffered messages within a bounded timeout and return remaining count."""
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            logger.error(
                "Flush timed out after %.1fs with %d undelivered message(s)",
                timeout,
                remaining,
            )
        if self.failed_deliveries:
            logger.error(
                "%d message(s) failed delivery: %s",
                len(self.failed_deliveries),
                self.failed_deliveries,
            )
        return remaining

    def close(self, timeout: float = 10.0) -> None:
        """Flush pending messages and raise if any failed or remained undelivered."""
        remaining = self.flush(timeout=timeout)
        if remaining > 0 or self.failed_deliveries:
            raise RuntimeError(
                f"Producer closed with remaining={remaining} and "
                f"failed_deliveries={len(self.failed_deliveries)}"
            )


def build_synthetic_events() -> list[FeedbackEvent]:
    """Build five synthetic customer feedback events for Phase 4 verification."""
    samples = [
        ("cust-201", "website", "Dashboard loading speed improved noticeably after the update."),
        ("cust-202", "mobile_app", "Push notifications are delayed by 15 minutes on iOS."),
        ("cust-203", "email", "Billing invoice PDF export worked cleanly for our finance team."),
        ("cust-204", "support_chat", "Checkout threw a 504 timeout when applying a promo code."),
        ("cust-205", "website", "Search filters are helpful, though dark mode contrast needs work."),
    ]
    return [
        FeedbackEvent(customer_id=customer_id, source=source, feedback=feedback)
        for customer_id, source, feedback in samples
    ]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for publishing synthetic or custom feedback events."""
    parser = argparse.ArgumentParser(
        description="Publish synthetic customer feedback events to Kafka.",
    )
    parser.add_argument(
        "--feedback",
        type=str,
        default=None,
        help="Optional custom feedback message to publish instead of the 5 defaults.",
    )
    parser.add_argument(
        "--customer-id",
        type=str,
        default="cust-custom-001",
        help="Customer ID for custom feedback (default: cust-custom-001).",
    )
    parser.add_argument(
        "--source",
        type=str,
        default="website",
        help="Feedback source for custom feedback (default: website).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point to publish feedback events to Kafka."""
    configure_logging()
    args = parse_args(argv)

    events = (
        [
            FeedbackEvent(
                customer_id=args.customer_id,
                source=args.source,
                feedback=args.feedback,
            )
        ]
        if args.feedback is not None
        else build_synthetic_events()
    )

    producer = FeedbackProducer()
    try:
        for event in events:
            logger.info(
                "Publishing event_id=%s customer_id=%s source=%s",
                event.event_id,
                event.customer_id,
                event.source,
            )
            producer.publish(event)
        producer.close(timeout=15.0)
        logger.info("Successfully published %d event(s).", producer.delivered_count)
        return 0
    except Exception:
        logger.exception("Failed while publishing feedback events.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
