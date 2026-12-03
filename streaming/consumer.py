"""Reusable Apache Kafka consumer for StreamIQ raw customer feedback events."""

import logging
import sys
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException

from streaming.kafka_config import (
    DEFAULT_DEMO_CONSUMER_GROUP,
    get_consumer_config,
    get_raw_topic,
)
from streaming.schemas import FeedbackEvent

LOG_FORMAT = "%(asctime)s | %(levelname)s | streamiq-consumer | %(name)s | %(message)s"
logger = logging.getLogger(__name__)


def configure_logging(level: int = logging.INFO) -> None:
    """Configure standard logging with timestamps, levels, and service name."""
    logging.basicConfig(level=level, format=LOG_FORMAT)


class FeedbackConsumer:
    """Consumes, validates, processes, and manually commits FeedbackEvent messages."""

    def __init__(
        self,
        topic: str | None = None,
        group_id: str = DEFAULT_DEMO_CONSUMER_GROUP,
        config: dict[str, Any] | None = None,
        consumer: Consumer | None = None,
    ) -> None:
        self.topic = topic or get_raw_topic()
        self._config = config or get_consumer_config(group_id=group_id)
        self._consumer = consumer or Consumer(self._config)
        self._subscribed = False
        self.processed_count = 0

    def process_event(self, event: FeedbackEvent) -> None:
        """Process a validated FeedbackEvent (logs event details in Phase 4)."""
        logger.info(
            "Processed event_id=%s customer_id=%s source=%s timestamp=%s feedback=%r",
            event.event_id,
            event.customer_id,
            event.source,
            event.timestamp.isoformat(),
            event.feedback,
        )

    def poll_once(self, timeout: float = 1.0) -> bool:
        """Poll for one message, validate/process it, and commit offset on success.

        Returns True if a message was processed and committed, False on empty poll
        or non-fatal partition EOF. Raises on Kafka errors, invalid payloads, or
        processing failures without committing the failed message's offset.
        """
        if not self._subscribed:
            self._consumer.subscribe([self.topic])
            self._subscribed = True

        msg = self._consumer.poll(timeout)
        if msg is None:
            return False

        err = msg.error()
        if err is not None:
            if err.code() == KafkaError._PARTITION_EOF:
                logger.debug(
                    "Reached end of partition topic=%s partition=%s offset=%s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )
                return False
            raise KafkaException(err)

        raw_value = msg.value()
        if raw_value is None:
            raise ValueError(
                f"Empty payload at topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}"
            )

        event = FeedbackEvent.from_json_bytes(raw_value)
        logger.info(
            "Consumed event_id=%s customer_id=%s source=%s topic=%s partition=%s offset=%s timestamp=%s feedback=%r",
            event.event_id,
            event.customer_id,
            event.source,
            msg.topic(),
            msg.partition(),
            msg.offset(),
            event.timestamp.isoformat(),
            event.feedback,
        )

        self.process_event(event)
        self._consumer.commit(message=msg, asynchronous=False)
        self.processed_count += 1
        logger.info(
            "Committed offset=%s for topic=%s partition=%s event_id=%s",
            msg.offset() + 1,
            msg.topic(),
            msg.partition(),
            event.event_id,
        )
        return True

    def run(self, poll_timeout: float = 1.0) -> None:
        """Continuously poll and process messages until stopped or an error occurs."""
        logger.info(
            "Starting consumer loop topic=%s group_id=%s",
            self.topic,
            self._config.get("group.id"),
        )
        try:
            while True:
                self.poll_once(timeout=poll_timeout)
        except KeyboardInterrupt:
            logger.info("Shutdown requested via Ctrl+C; stopping consumer.")
        finally:
            self.close()

    def close(self) -> None:
        """Close the underlying Kafka consumer cleanly."""
        logger.info("Closing Kafka consumer (processed_count=%d).", self.processed_count)
        self._consumer.close()


def main() -> int:
    """CLI entry point for running the StreamIQ feedback consumer continuously."""
    configure_logging()
    consumer = FeedbackConsumer()
    try:
        consumer.run()
        return 0
    except Exception:
        logger.exception("Consumer stopped due to an unrecoverable error.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
