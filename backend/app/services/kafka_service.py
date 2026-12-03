"""Reusable Kafka service integrating FeedbackProducer and AdminClient."""

import asyncio
from dataclasses import dataclass
import logging
import threading
import time
from typing import Any

from confluent_kafka.admin import AdminClient

from backend.app.core.config import settings
from backend.app.core.exceptions import (
    KafkaDeliveryError,
    KafkaDeliveryTimeoutError,
    KafkaQueueFullError,
    KafkaUnavailableError,
)
from backend.app.core.metrics import KAFKA_PUBLISH_TOTAL
from backend.app.schemas.kafka import (
    KafkaHealthResponse,
    KafkaMetricsResponse,
    KafkaPartitionInfo,
    KafkaTopicInfo,
)
from streaming.kafka_config import get_producer_config
from streaming.producer import FeedbackProducer
from streaming.schemas import FeedbackEvent

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DeliveryConfirmation:
    """Broker-confirmed delivery metadata for a single Kafka event."""

    topic: str
    partition: int
    offset: int
    latency_ms: float


class KafkaService:
    """Manages a process-wide FeedbackProducer, AdminClient, and delivery futures."""

    def __init__(
        self,
        producer: FeedbackProducer | None = None,
        admin_client: AdminClient | None = None,
    ) -> None:
        self._producer = producer
        self._admin_client = admin_client
        self._initialized = False
        self._started_at = time.monotonic()

        self._stop_event = threading.Event()
        self._poll_thread: threading.Thread | None = None

        self._metrics_lock = threading.Lock()
        self._total_publish_attempts = 0
        self._confirmed_deliveries = 0
        self._confirmed_failures = 0
        self._unknown_outcomes = 0
        self._pending_deliveries = 0
        self._total_confirmed_latency_ms = 0.0

    def startup(self) -> None:
        """Initialize reusable Kafka producer, AdminClient, and background poller."""
        self._started_at = time.monotonic()
        try:
            if self._producer is None:
                producer_cfg = get_producer_config(
                    client_id="streamiq-api-producer",
                    bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                )
                self._producer = FeedbackProducer(
                    topic=settings.KAFKA_RAW_TOPIC,
                    config=producer_cfg,
                )
            if self._admin_client is None:
                self._admin_client = AdminClient(
                    {
                        "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
                        "broker.address.family": "v4",
                    }
                )
            self._stop_event.clear()
            self._poll_thread = threading.Thread(
                target=self._poll_loop,
                name="streamiq-kafka-poll",
                daemon=True,
            )
            self._poll_thread.start()
            self._initialized = True
            logger.info(
                "KafkaService initialized (bootstrap_servers=%s topic=%s).",
                settings.KAFKA_BOOTSTRAP_SERVERS,
                settings.KAFKA_RAW_TOPIC,
            )
        except Exception as exc:
            self._initialized = False
            logger.warning(
                "KafkaService started in degraded state; initialization failed: %s",
                exc,
            )

    def _poll_loop(self) -> None:
        """Continuously service producer delivery callbacks on a daemon thread."""
        while not self._stop_event.is_set():
            if self._producer is not None:
                try:
                    self._producer.poll(0.1)
                except Exception:
                    logger.exception("Error while polling Kafka producer callbacks.")
            else:
                self._stop_event.wait(0.1)

    async def shutdown(self) -> None:
        """Stop background polling and flush pending producer events gracefully."""
        self._stop_event.set()
        if self._poll_thread is not None and self._poll_thread.is_alive():
            await asyncio.to_thread(self._poll_thread.join, 2.0)

        if self._producer is not None:
            try:
                remaining = await asyncio.to_thread(self._producer.flush, 10.0)
                if remaining > 0:
                    logger.warning(
                        "KafkaService shutdown flush finished with %d pending message(s).",
                        remaining,
                    )
            except Exception:
                logger.exception("Error flushing Kafka producer during shutdown.")

        self._initialized = False
        logger.info("KafkaService shut down.")

    async def publish_event(
        self,
        event: FeedbackEvent,
        timeout: float | None = None,
        request_id: str | None = None,
    ) -> DeliveryConfirmation:
        """Publish a FeedbackEvent and await broker-confirmed delivery metadata."""
        if not self._initialized or self._producer is None:
            raise KafkaUnavailableError()

        effective_timeout = (
            timeout if timeout is not None else settings.KAFKA_PUBLISH_TIMEOUT_SECONDS
        )
        loop = asyncio.get_running_loop()
        future: asyncio.Future[DeliveryConfirmation] = loop.create_future()
        start_ns = time.monotonic_ns()
        state = {"timed_out": False}

        with self._metrics_lock:
            self._total_publish_attempts += 1
            self._pending_deliveries += 1

        def _on_delivery(err: Any, msg: Any) -> None:
            latency_ms = (time.monotonic_ns() - start_ns) / 1_000_000.0
            with self._metrics_lock:
                self._pending_deliveries = max(0, self._pending_deliveries - 1)
                if err is not None:
                    self._confirmed_failures += 1
                    KAFKA_PUBLISH_TOTAL.labels(
                        service="fastapi",
                        topic=settings.KAFKA_RAW_TOPIC,
                        outcome="failure",
                    ).inc()
                else:
                    self._confirmed_deliveries += 1
                    self._total_confirmed_latency_ms += latency_ms
                    KAFKA_PUBLISH_TOTAL.labels(
                        service="fastapi",
                        topic=settings.KAFKA_RAW_TOPIC,
                        outcome="success",
                    ).inc()

            if state["timed_out"]:
                return

            if err is not None:
                error = KafkaDeliveryError(f"Kafka delivery failed: {err}")
                loop.call_soon_threadsafe(
                    lambda: None if future.done() else future.set_exception(error)
                )
                return

            confirmation = DeliveryConfirmation(
                topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                latency_ms=latency_ms,
            )
            loop.call_soon_threadsafe(
                lambda: None if future.done() else future.set_result(confirmation)
            )

        try:
            headers = {"x-request-id": request_id, "event_id": event.event_id} if request_id else {"event_id": event.event_id}
            self._producer.publish(
                event,
                max_queue_retries=1,
                on_delivery=_on_delivery,
                headers=headers,
            )
        except BufferError as exc:
            with self._metrics_lock:
                self._pending_deliveries = max(0, self._pending_deliveries - 1)
                self._confirmed_failures += 1
            KAFKA_PUBLISH_TOTAL.labels(
                service="fastapi",
                topic=settings.KAFKA_RAW_TOPIC,
                outcome="queue_full",
            ).inc()
            raise KafkaQueueFullError() from exc
        except Exception as exc:
            with self._metrics_lock:
                self._pending_deliveries = max(0, self._pending_deliveries - 1)
                self._confirmed_failures += 1
            KAFKA_PUBLISH_TOTAL.labels(
                service="fastapi",
                topic=settings.KAFKA_RAW_TOPIC,
                outcome="error",
            ).inc()
            raise KafkaUnavailableError(f"Failed to enqueue event to Kafka: {exc}") from exc

        try:
            return await asyncio.wait_for(future, timeout=effective_timeout)
        except asyncio.TimeoutError as exc:
            state["timed_out"] = True
            with self._metrics_lock:
                self._unknown_outcomes += 1
            KAFKA_PUBLISH_TOTAL.labels(
                service="fastapi",
                topic=settings.KAFKA_RAW_TOPIC,
                outcome="timeout",
            ).inc()
            raise KafkaDeliveryTimeoutError() from exc

    async def check_health(self) -> KafkaHealthResponse:
        """Verify Kafka broker connectivity via bounded AdminClient metadata lookup."""
        if not self._initialized or self._admin_client is None:
            raise KafkaUnavailableError("Kafka AdminClient is not initialized.")

        try:
            metadata = await asyncio.to_thread(
                self._admin_client.list_topics,
                timeout=settings.KAFKA_ADMIN_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            raise KafkaUnavailableError(
                f"Unable to reach Kafka broker: {exc}"
            ) from exc

        broker_ids = sorted(metadata.brokers.keys())
        if not broker_ids:
            raise KafkaUnavailableError("No Kafka brokers available in cluster metadata.")

        return KafkaHealthResponse(
            status="healthy",
            kafka_available=True,
            broker_count=len(broker_ids),
            broker_ids=broker_ids,
            message="Kafka cluster is reachable.",
        )

    async def get_topics_metadata(self) -> list[KafkaTopicInfo]:
        """Return metadata for configured StreamIQ topics without internal topics."""
        if not self._initialized or self._admin_client is None:
            raise KafkaUnavailableError("Kafka AdminClient is not initialized.")

        target_topics = [
            settings.KAFKA_RAW_TOPIC,
            settings.KAFKA_PROCESSED_TOPIC,
            settings.KAFKA_DLQ_TOPIC,
        ]
        try:
            metadata = await asyncio.to_thread(
                self._admin_client.list_topics,
                timeout=settings.KAFKA_ADMIN_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            raise KafkaUnavailableError(
                f"Unable to fetch Kafka topic metadata: {exc}"
            ) from exc

        topics_info: list[KafkaTopicInfo] = []
        for topic_name in target_topics:
            topic_meta = metadata.topics.get(topic_name)
            if topic_meta is None or topic_meta.error is not None:
                continue

            partitions: list[KafkaPartitionInfo] = []
            replication_factor = 0
            for part_id, part_meta in sorted(topic_meta.partitions.items()):
                replicas = list(part_meta.replicas)
                if replication_factor == 0 and replicas:
                    replication_factor = len(replicas)
                partitions.append(
                    KafkaPartitionInfo(
                        partition_id=part_id,
                        leader=part_meta.leader,
                        replicas=replicas,
                        isrs=list(part_meta.isrs),
                    )
                )

            topics_info.append(
                KafkaTopicInfo(
                    name=topic_name,
                    partition_count=len(partitions),
                    replication_factor=replication_factor,
                    partitions=partitions,
                )
            )
        return topics_info

    def get_metrics(self) -> KafkaMetricsResponse:
        """Return process-local FastAPI producer counters and uptime."""
        with self._metrics_lock:
            avg_latency = (
                round(self._total_confirmed_latency_ms / self._confirmed_deliveries, 2)
                if self._confirmed_deliveries > 0
                else None
            )
            return KafkaMetricsResponse(
                kafka_initialized=self._initialized,
                uptime_seconds=round(time.monotonic() - self._started_at, 2),
                total_publish_attempts=self._total_publish_attempts,
                confirmed_deliveries=self._confirmed_deliveries,
                confirmed_failures=self._confirmed_failures,
                unknown_outcomes=self._unknown_outcomes,
                pending_deliveries=self._pending_deliveries,
                avg_confirmed_latency_ms=avg_latency,
            )
