"""Independent Kafka live streaming consumer for FastAPI WebSocket fan-out.

Consumes `AnalyzedFeedbackEvent` records from `analyzed-feedback` on a dedicated
Kafka consumer owner thread (`streamiq-dashboard-group`, `latest` offset reset)
and bridges them through a thread-safe bounded handoff queue to the FastAPI
asyncio event loop. Never calls Groq or writes to PostgreSQL.
"""

from dataclasses import dataclass
import json
import logging
import queue
import threading
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, TopicPartition
from pydantic import ValidationError

from backend.app.core.config import settings
from streaming.dlq_handler import DeadLetterHandler
from streaming.kafka_config import (
    get_dlq_topic,
    get_live_consumer_config,
    get_processed_topic,
)
from streaming.schemas import AnalyzedFeedbackEvent

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LiveHandoffItem:
    """Validated Kafka analyzed event handed off to the FastAPI asyncio loop."""

    event: AnalyzedFeedbackEvent
    topic: str
    partition: int
    offset: int


@dataclass(frozen=True)
class LiveAckItem:
    """Acknowledgment from FastAPI dispatch layer back to Kafka owner thread."""

    topic: str
    partition: int
    offset: int
    event_id: str


class LiveFeedbackConsumer:
    """Non-blocking Kafka consumer bridging analyzed-feedback to FastAPI."""

    def __init__(
        self,
        *,
        topic: str | None = None,
        dlq_topic: str | None = None,
        group_id: str | None = None,
        auto_offset_reset: str | None = None,
        handoff_queue_size: int | None = None,
        consumer: Consumer | None = None,
        dlq_handler: DeadLetterHandler | None = None,
    ) -> None:
        self.topic = topic or get_processed_topic()
        self.dlq_topic = dlq_topic or get_dlq_topic()
        self.group_id = group_id or settings.KAFKA_LIVE_CONSUMER_GROUP
        self.auto_offset_reset = auto_offset_reset or settings.KAFKA_LIVE_AUTO_OFFSET_RESET
        self.handoff_queue_size = (
            settings.LIVE_STREAM_QUEUE_SIZE
            if handoff_queue_size is None
            else handoff_queue_size
        )

        self._consumer = consumer
        self._dlq_handler = dlq_handler

        self.handoff_queue: queue.Queue[LiveHandoffItem] = queue.Queue(
            maxsize=max(1, self.handoff_queue_size)
        )
        self.ack_queue: queue.Queue[LiveAckItem] = queue.Queue()

        self._owned_partitions: set[tuple[str, int]] = set()
        self._partition_lock = threading.Lock()
        self._paused_for_backpressure = False

        self._stop_event = threading.Event()
        self._owner_thread: threading.Thread | None = None

        self.running = False
        self.kafka_connected = False
        self.events_received = 0
        self.consumer_lag: int | None = None

    @property
    def assigned_partitions(self) -> list[int]:
        with self._partition_lock:
            return sorted(part for (_t, part) in self._owned_partitions)

    def _init_clients(self) -> None:
        if self._consumer is None:
            cfg = get_live_consumer_config(
                group_id=self.group_id,
                auto_offset_reset=self.auto_offset_reset,
            )
            self._consumer = Consumer(cfg)
        if self._dlq_handler is None:
            self._dlq_handler = DeadLetterHandler(dlq_topic=self.dlq_topic)

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._partition_lock:
            for tp in partitions:
                self._owned_partitions.add((tp.topic, tp.partition))
        self.kafka_connected = True
        logger.info(
            "LiveFeedbackConsumer partitions assigned: %s",
            [(tp.topic, tp.partition) for tp in partitions],
        )

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._partition_lock:
            for tp in partitions:
                self._owned_partitions.discard((tp.topic, tp.partition))
        logger.info(
            "LiveFeedbackConsumer partitions revoked: %s",
            [(tp.topic, tp.partition) for tp in partitions],
        )

    def _drain_acks_and_commit(self) -> None:
        assert self._consumer is not None
        while True:
            try:
                ack = self.ack_queue.get_nowait()
            except queue.Empty:
                break

            with self._partition_lock:
                still_owned = (ack.topic, ack.partition) in self._owned_partitions
            if not still_owned:
                continue

            tp = TopicPartition(ack.topic, ack.partition, ack.offset + 1)
            try:
                self._consumer.commit(offsets=[tp], asynchronous=False)
            except Exception as exc:
                logger.warning(
                    "Live consumer offset commit failed for event_id=%s: %s",
                    ack.event_id,
                    exc,
                )

    def _refresh_lag(self) -> None:
        if self._consumer is None:
            return
        with self._partition_lock:
            owned = [TopicPartition(t, p) for (t, p) in sorted(self._owned_partitions)]
        if not owned:
            return
        try:
            committed = self._consumer.committed(owned, timeout=1.0)
            lag = 0
            for tp in committed:
                _low, high = self._consumer.get_watermark_offsets(
                    TopicPartition(tp.topic, tp.partition), timeout=1.0, cached=False
                )
                if high >= 0 and tp.offset >= 0:
                    lag += max(0, high - tp.offset)
            self.consumer_lag = lag
        except Exception:
            pass

    def _owner_loop(self) -> None:
        assert self._consumer is not None
        self._consumer.subscribe(
            [self.topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )
        last_lag_check = time.monotonic()

        try:
            while not self._stop_event.is_set():
                self._drain_acks_and_commit()

                if time.monotonic() - last_lag_check >= 10.0:
                    self._refresh_lag()
                    last_lag_check = time.monotonic()

                # Apply backpressure when bounded handoff queue is full
                if self.handoff_queue.full():
                    if not self._paused_for_backpressure and self._owned_partitions:
                        with self._partition_lock:
                            tps = [TopicPartition(t, p) for (t, p) in self._owned_partitions]
                        self._consumer.pause(tps)
                        self._paused_for_backpressure = True
                        logger.warning("Live handoff queue full; paused Kafka partitions.")
                    self._consumer.poll(0.1)
                    continue

                if self._paused_for_backpressure and not self.handoff_queue.full():
                    with self._partition_lock:
                        tps = [TopicPartition(t, p) for (t, p) in self._owned_partitions]
                    if tps:
                        self._consumer.resume(tps)
                    self._paused_for_backpressure = False
                    logger.info("Live handoff queue drained; resumed Kafka partitions.")

                msg = self._consumer.poll(0.1)
                if msg is None:
                    continue

                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    self.kafka_connected = False
                    logger.warning("LiveFeedbackConsumer Kafka error: %s", err)
                    continue

                self.kafka_connected = True
                self.events_received += 1
                raw_value = msg.value()
                event_id: str | None = None

                try:
                    if raw_value is None:
                        raise ValueError("Empty analyzed-feedback payload.")
                    try:
                        parsed = json.loads(raw_value.decode("utf-8"))
                        if isinstance(parsed, dict) and isinstance(parsed.get("event_id"), str):
                            event_id = parsed["event_id"]
                    except Exception:
                        pass

                    event = AnalyzedFeedbackEvent.model_validate_json(
                        raw_value.decode("utf-8")
                    )
                    event_id = event.event_id
                except (UnicodeDecodeError, json.JSONDecodeError, ValidationError, ValueError) as exc:
                    logger.warning(
                        "Malformed analyzed event in live consumer event_id=%s; routing to DLQ: %s",
                        event_id or "unknown",
                        exc,
                    )
                    if self._dlq_handler is not None:
                        try:
                            self._dlq_handler.publish_dlq(
                                original_topic=msg.topic(),
                                original_partition=msg.partition(),
                                original_offset=msg.offset(),
                                failure_stage="live_stream_validation",
                                error_code="INVALID_LIVE_ANALYZED_EVENT",
                                error_message=str(exc),
                                attempt_count=1,
                                event_id=event_id,
                                raw_payload=raw_value,
                            )
                            self.ack_queue.put(
                                LiveAckItem(
                                    topic=msg.topic(),
                                    partition=msg.partition(),
                                    offset=msg.offset(),
                                    event_id=event_id or "unknown",
                                )
                            )
                        except Exception:
                            logger.exception("Failed publishing live consumer DLQ record.")
                    continue

                self.handoff_queue.put(
                    LiveHandoffItem(
                        event=event,
                        topic=msg.topic(),
                        partition=msg.partition(),
                        offset=msg.offset(),
                    )
                )
        finally:
            self._drain_acks_and_commit()
            self._refresh_lag()
            if self._dlq_handler is not None:
                self._dlq_handler.flush(2.0)
            self._consumer.close()
            self.running = False
            self.kafka_connected = False
            logger.info("LiveFeedbackConsumer stopped.")

    def start(self) -> None:
        """Initialize Kafka consumer and start dedicated owner thread."""
        if self._owner_thread is not None and self._owner_thread.is_alive():
            return
        self._init_clients()
        self._stop_event.clear()
        self.running = True
        self._owner_thread = threading.Thread(
            target=self._owner_loop,
            name="streamiq-live-kafka-owner",
            daemon=True,
        )
        self._owner_thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """Signal owner thread to stop and wait for clean Kafka consumer close."""
        self._stop_event.set()
        if self._owner_thread is not None and self._owner_thread.is_alive():
            self._owner_thread.join(timeout=timeout)
        self.running = False

    def acknowledge(self, item: LiveHandoffItem) -> None:
        """Enqueue a processed item for offset commit on the Kafka owner thread."""
        self.ack_queue.put(
            LiveAckItem(
                topic=item.topic,
                partition=item.partition,
                offset=item.offset,
                event_id=item.event.event_id,
            )
        )
