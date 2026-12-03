"""Independent Kafka storage consumer persisting AnalyzedFeedbackEvent to PostgreSQL."""

import argparse
import asyncio
from dataclasses import dataclass
import json
import logging
import sys
import time
from typing import Any, Callable

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from backend.app.core.config import settings
from backend.app.core.logging import configure_logging as configure_structured_logging
from backend.app.core.metrics import (
    DB_INSERTS_TOTAL,
    DB_WRITE_DURATION_SECONDS,
    WORKER_EVENTS_PROCESSED_TOTAL,
    WORKER_UPTIME_SECONDS,
    WorkerMetricsServer,
)
from backend.app.core.reliability import FailureClassification, classify_failure, retry_async
from backend.app.db.repository import FeedbackRepository
from backend.app.db.session import AsyncSessionFactory, dispose_engine
from streaming.dlq_handler import DeadLetterHandler
from streaming.kafka_config import (
    get_dlq_topic,
    get_processed_topic,
    get_storage_consumer_config,
)
from streaming.schemas import AnalyzedFeedbackEvent

LOG_FORMAT = "%(asctime)s | %(levelname)s | streamiq-storage-consumer | %(name)s | %(message)s"
logger = logging.getLogger(__name__)


def configure_logging(level: int = logging.INFO) -> None:
    """Configure standard logging with timestamps, levels, and service name."""
    configure_structured_logging("streamiq-storage-consumer", level=level)


@dataclass(frozen=True)
class StorageMetrics:
    """Process-local metrics for FeedbackStorageConsumer."""

    events_received: int
    records_inserted: int
    duplicates_skipped: int
    db_failures: int
    dlq_events: int
    offsets_committed: int
    avg_persistence_latency_ms: float | None
    throughput_events_per_sec: float
    consumer_lag: int | None
    uptime_seconds: float


class FeedbackStorageConsumer:
    """Consumes analyzed-feedback from Kafka and persists idempotently to PostgreSQL."""

    def __init__(
        self,
        *,
        topic: str | None = None,
        dlq_topic: str | None = None,
        group_id: str | None = None,
        auto_offset_reset: str | None = None,
        max_events: int | None = None,
        max_db_retries: int = 2,
        db_retry_backoff_seconds: float = 0.5,
        consumer: Consumer | None = None,
        repository: FeedbackRepository | None = None,
        session_factory: Callable[[], Any] | None = None,
        dlq_handler: DeadLetterHandler | None = None,
        dispose_on_close: bool = True,
        metrics_port: int | None = None,
        enable_metrics_server: bool = True,
    ) -> None:
        self.topic = topic or get_processed_topic()
        self.dlq_topic = dlq_topic or get_dlq_topic()
        self.group_id = group_id or settings.KAFKA_STORAGE_CONSUMER_GROUP
        self.auto_offset_reset = auto_offset_reset or settings.KAFKA_STORAGE_AUTO_OFFSET_RESET
        self.max_events = settings.STORAGE_MAX_EVENTS if max_events is None else max_events
        self.max_db_retries = max_db_retries
        self.db_retry_backoff_seconds = db_retry_backoff_seconds

        self._consumer = consumer
        self._repository = repository or FeedbackRepository()
        self._session_factory = session_factory or AsyncSessionFactory
        self._dlq_handler = dlq_handler
        self._dispose_on_close = dispose_on_close and session_factory is None
        self._metrics_port = (
            settings.STORAGE_METRICS_PORT if metrics_port is None else metrics_port
        )
        self._enable_metrics_server = enable_metrics_server
        self._metrics_server: WorkerMetricsServer | None = None

        self._owned_partitions: set[tuple[str, int]] = set()
        self._subscribed = False
        self._started_at = time.monotonic()

        self._events_received = 0
        self._records_inserted = 0
        self._duplicates_skipped = 0
        self._db_failures = 0
        self._dlq_events = 0
        self._offsets_committed = 0
        self._total_persist_ms = 0.0
        self._last_lag: int | None = None

    def _init_clients(self) -> None:
        if self._consumer is None:
            cfg = get_storage_consumer_config(
                group_id=self.group_id,
                auto_offset_reset=self.auto_offset_reset,
            )
            self._consumer = Consumer(cfg)
        if self._dlq_handler is None:
            self._dlq_handler = DeadLetterHandler(
                dlq_topic=self.dlq_topic,
                service_name="storage-consumer",
            )

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            self._owned_partitions.add((tp.topic, tp.partition))
        logger.info("Partitions assigned: %s", [(tp.topic, tp.partition) for tp in partitions])

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            self._owned_partitions.discard((tp.topic, tp.partition))
        logger.info("Partitions revoked: %s", [(tp.topic, tp.partition) for tp in partitions])

    def _refresh_lag(self) -> None:
        if self._consumer is None or not self._owned_partitions:
            return
        try:
            owned = [TopicPartition(t, p) for (t, p) in sorted(self._owned_partitions)]
            committed = self._consumer.committed(owned, timeout=1.0)
            lag = 0
            for tp in committed:
                _low, high = self._consumer.get_watermark_offsets(
                    TopicPartition(tp.topic, tp.partition), timeout=1.0, cached=False
                )
                if high >= 0 and tp.offset >= 0:
                    lag += max(0, high - tp.offset)
            self._last_lag = lag
        except Exception:
            pass

    async def _persist_with_retries(
        self,
        event: AnalyzedFeedbackEvent,
        *,
        kafka_topic: str,
        kafka_partition: int,
        kafka_offset: int,
    ) -> bool:
        """Persist event to PostgreSQL with bounded exponential backoff + jitter."""

        async def _attempt() -> bool:
            try:
                async with self._session_factory() as session:
                    try:
                        inserted = await self._repository.insert_analyzed_feedback(
                            session,
                            event,
                            kafka_topic=kafka_topic,
                            kafka_partition=kafka_partition,
                            kafka_offset=kafka_offset,
                        )
                        await session.commit()
                        return inserted
                    except Exception:
                        await session.rollback()
                        raise
            except (SQLAlchemyError, OSError) as exc:
                self._db_failures += 1
                DB_INSERTS_TOTAL.labels(outcome="failure").inc()
                raise

        def _on_retry(
            attempt: int,
            delay: float,
            classification: FailureClassification,
        ) -> None:
            logger.warning(
                "Retrying PostgreSQL write attempt=%d/%d delay_s=%.2f event_id=%s error_code=%s",
                attempt,
                self.max_db_retries,
                delay,
                event.event_id,
                classification.error_code,
            )

        try:
            return await retry_async(
                _attempt,
                max_retries=self.max_db_retries,
                base_delay_seconds=max(0.05, self.db_retry_backoff_seconds),
                max_delay_seconds=settings.RETRY_MAX_DELAY_SECONDS,
                max_elapsed_seconds=settings.RETRY_MAX_ELAPSED_SECONDS,
                classifier=classify_failure,
                on_retry=_on_retry,
            )
        except Exception as exc:
            raise RuntimeError(
                f"Database persistence failed after {self.max_db_retries + 1} attempts"
            ) from exc

    def _commit_offset(self, msg: Any, event_id: str | None) -> None:
        assert self._consumer is not None
        key = (msg.topic(), msg.partition())
        if key not in self._owned_partitions:
            logger.warning(
                "Skipping offset commit for revoked partition %s[%d] event_id=%s",
                msg.topic(),
                msg.partition(),
                event_id or "unknown",
            )
            return
        tp = TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)
        self._consumer.commit(offsets=[tp], asynchronous=False)
        self._offsets_committed += 1
        logger.info(
            "Committed offset=%d topic=%s partition=%d event_id=%s",
            msg.offset() + 1,
            msg.topic(),
            msg.partition(),
            event_id or "unknown",
        )

    async def poll_once(self, timeout: float = 0.5) -> bool:
        """Poll one message, persist to PostgreSQL or DLQ, and commit Kafka offset."""
        assert self._consumer is not None
        if not self._subscribed:
            self._consumer.subscribe(
                [self.topic],
                on_assign=self._on_assign,
                on_revoke=self._on_revoke,
            )
            self._subscribed = True

        msg = self._consumer.poll(timeout)
        if msg is None:
            return False

        err = msg.error()
        if err is not None:
            if err.code() == KafkaError._PARTITION_EOF:
                return False
            raise KafkaException(err)

        self._events_received += 1
        raw_value = msg.value()
        event_id: str | None = None

        try:
            if raw_value is None:
                raise ValueError("Empty analyzed-feedback message payload.")
            try:
                parsed = json.loads(raw_value.decode("utf-8"))
                if isinstance(parsed, dict) and isinstance(parsed.get("event_id"), str):
                    event_id = parsed["event_id"]
            except Exception:
                pass

            event = AnalyzedFeedbackEvent.model_validate_json(raw_value.decode("utf-8"))
            event_id = event.event_id
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError, ValueError) as exc:
            logger.warning(
                "Malformed analyzed event_id=%s source=%s[%d]@%d; routing to DLQ: %s",
                event_id or "unknown",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                exc,
            )
            assert self._dlq_handler is not None
            self._dlq_handler.publish_dlq(
                original_topic=msg.topic(),
                original_partition=msg.partition(),
                original_offset=msg.offset(),
                failure_stage="storage_validation",
                error_code="INVALID_ANALYZED_EVENT",
                error_message=str(exc),
                attempt_count=1,
                consumer_group=self.group_id,
                error_type=type(exc).__name__,
                event_id=event_id,
                raw_payload=raw_value,
            )
            self._dlq_events += 1
            WORKER_EVENTS_PROCESSED_TOTAL.labels(
                service="storage-consumer",
                outcome="dlq",
            ).inc()
            self._commit_offset(msg, event_id)
            return True

        start = time.monotonic()
        inserted = await self._persist_with_retries(
            event,
            kafka_topic=msg.topic(),
            kafka_partition=msg.partition(),
            kafka_offset=msg.offset(),
        )
        elapsed_seconds = time.monotonic() - start
        elapsed_ms = elapsed_seconds * 1000.0
        self._total_persist_ms += elapsed_ms
        DB_WRITE_DURATION_SECONDS.observe(elapsed_seconds)
        WORKER_EVENTS_PROCESSED_TOTAL.labels(
            service="storage-consumer",
            outcome="inserted" if inserted else "duplicate",
        ).inc()

        if inserted:
            self._records_inserted += 1
            logger.info(
                "Inserted event_id=%s topic=%s partition=%d offset=%d latency_ms=%.2f",
                event.event_id,
                msg.topic(),
                msg.partition(),
                msg.offset(),
                elapsed_ms,
            )
        else:
            self._duplicates_skipped += 1
            logger.info(
                "Duplicate skipped event_id=%s topic=%s partition=%d offset=%d",
                event.event_id,
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

        self._commit_offset(msg, event.event_id)
        return True

    def get_metrics(self) -> StorageMetrics:
        """Return process-local storage consumer metrics."""
        elapsed = max(0.0, time.monotonic() - self._started_at)
        persisted = self._records_inserted + self._duplicates_skipped
        avg_ms = round(self._total_persist_ms / persisted, 2) if persisted > 0 else None
        throughput = round(self._offsets_committed / elapsed, 3) if elapsed > 0 else 0.0
        return StorageMetrics(
            events_received=self._events_received,
            records_inserted=self._records_inserted,
            duplicates_skipped=self._duplicates_skipped,
            db_failures=self._db_failures,
            dlq_events=self._dlq_events,
            offsets_committed=self._offsets_committed,
            avg_persistence_latency_ms=avg_ms,
            throughput_events_per_sec=throughput,
            consumer_lag=self._last_lag,
            uptime_seconds=round(elapsed, 2),
        )

    def _log_summary(self, label: str = "Final summary") -> None:
        m = self.get_metrics()
        logger.info(
            "%s | received=%d inserted=%d duplicates_skipped=%d db_failures=%d dlq=%d "
            "committed=%d avg_persist_ms=%s throughput=%.3f/s lag=%s uptime=%.2fs",
            label,
            m.events_received,
            m.records_inserted,
            m.duplicates_skipped,
            m.db_failures,
            m.dlq_events,
            m.offsets_committed,
            m.avg_persistence_latency_ms,
            m.throughput_events_per_sec,
            m.consumer_lag,
            m.uptime_seconds,
        )

    async def run_async(self) -> StorageMetrics:
        """Run the storage consumer loop until max_events is reached or Ctrl+C."""
        self._started_at = time.monotonic()
        self._init_clients()
        if self._enable_metrics_server:
            self._metrics_server = WorkerMetricsServer(port=self._metrics_port)
            self._metrics_server.start()
        logger.info(
            "Starting FeedbackStorageConsumer topic=%s group_id=%s offset_reset=%s max_events=%s",
            self.topic,
            self.group_id,
            self.auto_offset_reset,
            self.max_events if self.max_events > 0 else "continuous",
        )
        finalized = 0
        try:
            while self.max_events == 0 or finalized < self.max_events:
                WORKER_UPTIME_SECONDS.labels(service="storage-consumer").set(
                    max(0.0, time.monotonic() - self._started_at)
                )
                if await self.poll_once(timeout=0.5):
                    finalized += 1
        except (KeyboardInterrupt, asyncio.CancelledError):
            logger.info("Graceful shutdown requested; closing storage consumer.")
        finally:
            self._refresh_lag()
            if self._consumer is not None:
                self._consumer.close()
            if self._dlq_handler is not None:
                self._dlq_handler.flush(5.0)
            if self._dispose_on_close:
                await dispose_engine()
            if self._metrics_server is not None:
                self._metrics_server.stop()
            self._log_summary("Final summary")
        return self.get_metrics()

    def run(self) -> StorageMetrics:
        """Synchronous entry point running the asyncio storage loop."""
        return asyncio.run(self.run_async())


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse and validate CLI arguments for the storage consumer."""
    parser = argparse.ArgumentParser(
        description="Consume analyzed-feedback from Kafka and persist to PostgreSQL.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=settings.STORAGE_MAX_EVENTS,
        help="Finite number of events to finalize (0 = continuous).",
    )
    parser.add_argument(
        "--offset-reset",
        choices=("earliest", "latest"),
        default=settings.KAFKA_STORAGE_AUTO_OFFSET_RESET,
        help="Consumer auto.offset.reset policy when no committed offset exists.",
    )
    parser.add_argument(
        "--group-id",
        type=str,
        default=settings.KAFKA_STORAGE_CONSUMER_GROUP,
        help="Kafka consumer group ID.",
    )
    args = parser.parse_args(argv)
    if args.max_events < 0:
        parser.error("--max-events must be >= 0.")
    if not args.group_id.strip():
        parser.error("--group-id must be non-empty.")
    return args


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for FeedbackStorageConsumer."""
    configure_logging()
    args = parse_args(argv)
    consumer = FeedbackStorageConsumer(
        group_id=args.group_id.strip(),
        auto_offset_reset=args.offset_reset,
        max_events=args.max_events,
    )
    try:
        consumer.run()
        return 0
    except KeyboardInterrupt:
        return 0
    except Exception:
        logger.exception("FeedbackStorageConsumer stopped due to an error.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
