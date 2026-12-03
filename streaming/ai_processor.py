"""Real-time Kafka AI stream processor for StreamIQ.

Consumes raw feedback events from `raw-feedback`, enriches them using the
Groq-powered `AIService`, publishes `AnalyzedFeedbackEvent` records to
`analyzed-feedback`, routes permanently invalid events to `feedback-dlq`, and
commits source offsets synchronously only after broker-confirmed downstream
delivery (at-least-once processing semantics).
"""

import argparse
import asyncio
from dataclasses import dataclass
import json
import logging
import os
import queue
import sys
import threading
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from pydantic import ValidationError

from backend.app.core.config import settings
from backend.app.core.exceptions import (
    AIAuthenticationError,
    AIConfigurationError,
    AIInvalidOutputError,
    CircuitBreakerOpenError,
)
from backend.app.core.logging import configure_logging as configure_structured_logging
from backend.app.core.metrics import (
    KAFKA_PUBLISH_TOTAL,
    WORKER_EVENTS_PROCESSED_TOTAL,
    WORKER_IN_FLIGHT_EVENTS,
    WORKER_UPTIME_SECONDS,
    WorkerMetricsServer,
)
from backend.app.core.reliability import CircuitState, classify_failure
from backend.app.services.ai_service import AIService
from backend.app.services.groq_service import GroqService
from streaming.dlq_handler import DeadLetterHandler
from streaming.kafka_config import (
    get_ai_consumer_config,
    get_dlq_topic,
    get_processed_topic,
    get_producer_config,
    get_raw_topic,
)
from streaming.rate_limiter import SlidingWindowRateLimiter
from streaming.schemas import AnalyzedFeedbackEvent, FeedbackEvent

LOG_FORMAT = "%(asctime)s | %(levelname)s | streamiq-ai-processor | %(name)s | %(message)s"
logger = logging.getLogger(__name__)


def configure_logging(level: int = logging.INFO) -> None:
    """Configure standard logging with timestamps, levels, and service name."""
    configure_structured_logging("streamiq-ai-processor", level=level)


@dataclass(frozen=True)
class WorkerMetrics:
    """Process-local AI stream worker metrics snapshot."""

    total_events_received: int
    successfully_analyzed_events: int
    successfully_published_events: int
    dead_letter_events: int
    failed_processing_attempts: int
    retry_attempts: int
    rate_limit_errors: int
    in_flight_events: int
    committed_source_events: int
    avg_llm_latency_ms: float | None
    avg_end_to_end_latency_ms: float | None
    input_tokens: int
    output_tokens: int
    throughput_events_per_sec: float
    consumer_lag: int | None
    uptime_seconds: float


@dataclass
class _CompletionItem:
    topic: str
    partition: int
    offset: int
    event_id: str | None
    action: str  # "commit" | "fatal"
    error_message: str | None = None


class AIStreamProcessor:
    """Kafka-to-Groq-to-Kafka stream processor with per-partition ordering."""

    def __init__(
        self,
        *,
        source_topic: str | None = None,
        output_topic: str | None = None,
        dlq_topic: str | None = None,
        group_id: str | None = None,
        auto_offset_reset: str | None = None,
        max_events: int | None = None,
        max_concurrent_events: int | None = None,
        max_requests_per_minute: int | None = None,
        max_in_flight_events: int | None = None,
        shutdown_timeout_seconds: float | None = None,
        metrics_interval_seconds: float | None = None,
        consumer: Consumer | None = None,
        output_producer: Producer | None = None,
        dlq_handler: DeadLetterHandler | None = None,
        groq_service: GroqService | None = None,
        ai_service: AIService | None = None,
        rate_limiter: SlidingWindowRateLimiter | None = None,
        metrics_port: int | None = None,
        enable_metrics_server: bool = True,
    ) -> None:
        self.source_topic = source_topic or get_raw_topic()
        self.output_topic = output_topic or get_processed_topic()
        self.dlq_topic = dlq_topic or get_dlq_topic()
        self.group_id = group_id or os.getenv("KAFKA_CONSUMER_GROUP", "ai-processing-group")
        self.auto_offset_reset = auto_offset_reset or settings.KAFKA_AI_AUTO_OFFSET_RESET

        self.max_events = settings.AI_MAX_EVENTS if max_events is None else max_events
        self.max_concurrent_events = (
            settings.AI_MAX_CONCURRENT_EVENTS
            if max_concurrent_events is None
            else max_concurrent_events
        )
        self.max_requests_per_minute = (
            settings.AI_MAX_REQUESTS_PER_MINUTE
            if max_requests_per_minute is None
            else max_requests_per_minute
        )
        self.max_in_flight_events = (
            settings.AI_MAX_IN_FLIGHT_EVENTS
            if max_in_flight_events is None
            else max_in_flight_events
        )
        self.shutdown_timeout_seconds = (
            settings.AI_SHUTDOWN_TIMEOUT_SECONDS
            if shutdown_timeout_seconds is None
            else shutdown_timeout_seconds
        )
        self.metrics_interval_seconds = (
            settings.AI_METRICS_INTERVAL_SECONDS
            if metrics_interval_seconds is None
            else metrics_interval_seconds
        )

        self._consumer = consumer
        self._output_producer = output_producer
        self._dlq_handler = dlq_handler
        self._owns_groq = groq_service is None
        self._groq_service = groq_service or GroqService(
            max_concurrent_requests=self.max_concurrent_events,
            service_name="ai-processor",
        )
        self._ai_service = ai_service or AIService(groq_service=self._groq_service)
        self._rate_limiter = rate_limiter or SlidingWindowRateLimiter(
            max_requests_per_minute=self.max_requests_per_minute,
            max_concurrent=self.max_concurrent_events,
        )
        self._metrics_port = settings.AI_METRICS_PORT if metrics_port is None else metrics_port
        self._enable_metrics_server = enable_metrics_server
        self._metrics_server: WorkerMetricsServer | None = None

        self._owned_partitions: set[tuple[str, int]] = set()
        self._circuit_paused_partitions: set[tuple[str, int]] = set()
        self._partition_lock = threading.Lock()
        self._completion_queue: queue.Queue[_CompletionItem] = queue.Queue()
        self._active_tasks: set[asyncio.Task[Any]] = set()

        self._stop_requested = threading.Event()
        self._fatal_error: str | None = None
        self._dispatched_count = 0
        self._in_flight_count = 0
        self._last_measured_lag: int | None = None

        self._metrics_lock = threading.Lock()
        self._started_at = time.monotonic()
        self._total_received = 0
        self._analyzed_ok = 0
        self._published_ok = 0
        self._dlq_ok = 0
        self._failed_attempts = 0
        self._committed_ok = 0
        self._total_llm_latency_ms = 0.0
        self._total_e2e_latency_ms = 0.0
        self._total_input_tokens = 0
        self._total_output_tokens = 0

    def _init_kafka_clients(self) -> None:
        if self._consumer is None:
            cfg = get_ai_consumer_config(
                group_id=self.group_id,
                auto_offset_reset=self.auto_offset_reset,
            )
            self._consumer = Consumer(cfg)
        if self._output_producer is None:
            self._output_producer = Producer(
                get_producer_config(client_id="streamiq-ai-output-producer")
            )
        if self._dlq_handler is None:
            self._dlq_handler = DeadLetterHandler(
                dlq_topic=self.dlq_topic,
                service_name="ai-processor",
            )

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._partition_lock:
            for tp in partitions:
                self._owned_partitions.add((tp.topic, tp.partition))
        assigned_desc = [(tp.topic, tp.partition) for tp in partitions]
        logger.info("Partitions assigned: %s", assigned_desc)

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        with self._partition_lock:
            for tp in partitions:
                self._owned_partitions.discard((tp.topic, tp.partition))
        revoked_desc = [(tp.topic, tp.partition) for tp in partitions]
        logger.info("Partitions revoked: %s", revoked_desc)

    def _publish_analyzed_sync(self, analyzed: AnalyzedFeedbackEvent) -> tuple[int, int]:
        """Publish an AnalyzedFeedbackEvent to analyzed-feedback and await confirmation."""
        assert self._output_producer is not None
        state: dict[str, Any] = {"done": False, "error": None, "msg": None}

        def _on_delivery(err: Any, msg: Any) -> None:
            state["done"] = True
            state["error"] = err
            state["msg"] = msg

        self._output_producer.produce(
            topic=self.output_topic,
            key=analyzed.customer_id.encode("utf-8"),
            value=analyzed.model_dump_json().encode("utf-8"),
            on_delivery=_on_delivery,
        )
        remaining = self._output_producer.flush(10.0)
        if remaining > 0 or not state["done"]:
            raise RuntimeError("Timed out waiting for analyzed-feedback broker confirmation.")
        if state["error"] is not None:
            raise RuntimeError(f"Output delivery failed: {state['error']}")

        msg = state["msg"]
        return (msg.partition() if msg else -1, msg.offset() if msg else -1)

    async def _process_message(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        raw_value: bytes | None,
        stop_event: asyncio.Event,
    ) -> None:
        """Validate, analyze with Groq, publish downstream, and enqueue offset commit."""
        e2e_start = time.monotonic()
        event_id: str | None = None

        try:
            if raw_value is None:
                raise ValueError("Empty Kafka message payload.")

            # Try extracting event_id early for logging & DLQ traceability even if schema fails.
            try:
                parsed_json = json.loads(raw_value.decode("utf-8"))
                if isinstance(parsed_json, dict) and isinstance(
                    parsed_json.get("event_id"), str
                ):
                    event_id = parsed_json["event_id"]
            except Exception:
                pass

            event = FeedbackEvent.from_json_bytes(raw_value)
            event_id = event.event_id
            logger.info(
                "Event received event_id=%s topic=%s partition=%d offset=%d stage=consume",
                event_id,
                topic,
                partition,
                offset,
            )

        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError, ValueError) as exc:
            logger.warning(
                "Permanent payload failure event_id=%s topic=%s partition=%d offset=%d stage=validation error=%s",
                event_id or "unknown",
                topic,
                partition,
                offset,
                exc,
            )
            with self._metrics_lock:
                self._failed_attempts += 1
            action = await self._route_to_dlq(
                topic=topic,
                partition=partition,
                offset=offset,
                stage="validation",
                error_code="INVALID_PAYLOAD",
                error_message=str(exc),
                event_id=event_id,
                raw_payload=raw_value,
            )
            self._completion_queue.put(
                _CompletionItem(topic, partition, offset, event_id, action)
            )
            return

        # LLM analysis (rate-limited, with circuit breaker + bounded retries inside GroqService)
        try:
            async with self._rate_limiter:
                if stop_event.is_set():
                    self._completion_queue.put(
                        _CompletionItem(topic, partition, offset, event_id, "shutdown", "Shutdown requested")
                    )
                    return
                analyzed = await self._ai_service.analyze_event(event)

            with self._metrics_lock:
                self._analyzed_ok += 1
                self._total_llm_latency_ms += analyzed.processing_latency_ms
                if analyzed.input_tokens is not None:
                    self._total_input_tokens += analyzed.input_tokens
                if analyzed.output_tokens is not None:
                    self._total_output_tokens += analyzed.output_tokens

            logger.info(
                "AI analysis completed event_id=%s topic=%s partition=%d offset=%d stage=ai_analysis sentiment=%s priority=%s latency_ms=%.2f",
                event_id,
                topic,
                partition,
                offset,
                analyzed.analysis.sentiment,
                analyzed.analysis.priority,
                analyzed.processing_latency_ms,
            )

        except asyncio.CancelledError:
            self._completion_queue.put(
                _CompletionItem(topic, partition, offset, event_id, "shutdown", "Shutdown requested")
            )
            return

        except CircuitBreakerOpenError as exc:
            logger.warning(
                "Circuit breaker OPEN; pausing partition event_id=%s topic=%s partition=%d offset=%d",
                event_id,
                topic,
                partition,
                offset,
            )
            with self._metrics_lock:
                self._failed_attempts += 1
            WORKER_EVENTS_PROCESSED_TOTAL.labels(
                service="ai-processor",
                outcome="circuit_open",
            ).inc()
            self._completion_queue.put(
                _CompletionItem(topic, partition, offset, event_id, "pause_circuit", exc.message)
            )
            return

        except AIInvalidOutputError as exc:
            logger.warning(
                "Permanent AI output failure event_id=%s topic=%s partition=%d offset=%d stage=ai_analysis error=%s",
                event_id,
                topic,
                partition,
                offset,
                exc.message,
            )
            with self._metrics_lock:
                self._failed_attempts += 1
            WORKER_EVENTS_PROCESSED_TOTAL.labels(
                service="ai-processor",
                outcome="dlq",
            ).inc()
            action = await self._route_to_dlq(
                topic=topic,
                partition=partition,
                offset=offset,
                stage="ai_analysis",
                error_code=exc.code,
                error_message=exc.message,
                event_id=event_id,
                raw_payload=raw_value,
            )
            self._completion_queue.put(
                _CompletionItem(topic, partition, offset, event_id, action)
            )
            return

        except (AIConfigurationError, AIAuthenticationError) as exc:
            logger.error(
                "Fatal AI configuration/auth failure event_id=%s stage=ai_analysis error_code=%s",
                event_id,
                exc.code,
            )
            with self._metrics_lock:
                self._failed_attempts += 1
            WORKER_EVENTS_PROCESSED_TOTAL.labels(
                service="ai-processor",
                outcome="auth_config_error",
            ).inc()
            self._completion_queue.put(
                _CompletionItem(topic, partition, offset, event_id, "fatal", exc.message)
            )
            return

        except Exception as exc:
            classification = classify_failure(exc)
            logger.error(
                "AI processing failure event_id=%s topic=%s partition=%d offset=%d stage=ai_analysis category=%s error_code=%s",
                event_id,
                topic,
                partition,
                offset,
                classification.category.value,
                classification.error_code,
            )
            with self._metrics_lock:
                self._failed_attempts += 1
            WORKER_EVENTS_PROCESSED_TOTAL.labels(
                service="ai-processor",
                outcome=classification.category.value,
            ).inc()
            if classification.retryable:
                self._completion_queue.put(
                    _CompletionItem(
                        topic,
                        partition,
                        offset,
                        event_id,
                        "pause_circuit",
                        classification.sanitized_message,
                    )
                )
            else:
                self._completion_queue.put(
                    _CompletionItem(
                        topic,
                        partition,
                        offset,
                        event_id,
                        "fatal",
                        classification.sanitized_message,
                    )
                )
            return

        # Publish enriched event to analyzed-feedback
        try:
            out_part, out_off = await asyncio.to_thread(
                self._publish_analyzed_sync, analyzed
            )
            e2e_ms = (time.monotonic() - e2e_start) * 1000.0
            with self._metrics_lock:
                self._published_ok += 1
                self._total_e2e_latency_ms += e2e_ms
            KAFKA_PUBLISH_TOTAL.labels(
                service="ai-processor",
                topic=self.output_topic,
                outcome="success",
            ).inc()
            WORKER_EVENTS_PROCESSED_TOTAL.labels(
                service="ai-processor",
                outcome="published",
            ).inc()

            logger.info(
                "Enriched event published event_id=%s out_topic=%s out_partition=%d out_offset=%d e2e_latency_ms=%.2f",
                event_id,
                self.output_topic,
                out_part,
                out_off,
                e2e_ms,
            )
            self._completion_queue.put(
                _CompletionItem(topic, partition, offset, event_id, "commit")
            )
        except Exception as exc:
            logger.error(
                "Output publish failed event_id=%s topic=%s partition=%d offset=%d stage=publish error=%s",
                event_id,
                topic,
                partition,
                offset,
                exc,
            )
            with self._metrics_lock:
                self._failed_attempts += 1
            self._completion_queue.put(
                _CompletionItem(topic, partition, offset, event_id, "fatal", str(exc))
            )

    async def _route_to_dlq(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        stage: str,
        error_code: str,
        error_message: str,
        event_id: str | None,
        raw_payload: bytes | None,
    ) -> str:
        """Publish to feedback-dlq; return 'commit' only if DLQ delivery succeeded."""
        assert self._dlq_handler is not None
        try:
            await asyncio.to_thread(
                self._dlq_handler.publish_dlq,
                original_topic=topic,
                original_partition=partition,
                original_offset=offset,
                failure_stage=stage,
                error_code=error_code,
                error_message=error_message,
                attempt_count=1,
                event_id=event_id,
                raw_payload=raw_payload,
            )
            with self._metrics_lock:
                self._dlq_ok += 1
            return "commit"
        except Exception as dlq_exc:
            logger.error(
                "DLQ publish failed event_id=%s source=%s[%d]@%d; offset will NOT be committed: %s",
                event_id or "unknown",
                topic,
                partition,
                offset,
                dlq_exc,
            )
            return "fatal"

    def _drain_completions(self) -> None:
        """Process completed items on the consumer owner thread (commit & resume)."""
        assert self._consumer is not None
        while True:
            try:
                item = self._completion_queue.get_nowait()
            except queue.Empty:
                break

            self._in_flight_count = max(0, self._in_flight_count - 1)
            tp = TopicPartition(item.topic, item.partition, item.offset + 1)

            if item.action == "shutdown":
                continue

            if item.action == "pause_circuit":
                with self._partition_lock:
                    still_owned = (item.topic, item.partition) in self._owned_partitions
                if still_owned:
                    try:
                        self._consumer.seek(TopicPartition(item.topic, item.partition, item.offset))
                    except Exception:
                        pass
                    self._circuit_paused_partitions.add((item.topic, item.partition))
                continue

            if item.action == "fatal":
                self._fatal_error = item.error_message or "Fatal processing error"
                self._stop_requested.set()
                continue

            with self._partition_lock:
                still_owned = (item.topic, item.partition) in self._owned_partitions

            if not still_owned:
                logger.warning(
                    "Skipping commit for revoked partition %s[%d] offset=%d event_id=%s",
                    item.topic,
                    item.partition,
                    item.offset,
                    item.event_id,
                )
                continue

            self._consumer.commit(offsets=[tp], asynchronous=False)
            with self._metrics_lock:
                self._committed_ok += 1
            logger.info(
                "Offset committed event_id=%s topic=%s partition=%d offset=%d",
                item.event_id,
                item.topic,
                item.partition,
                item.offset + 1,
            )

            budget_reached = (
                self.max_events > 0 and self._dispatched_count >= self.max_events
            )
            if not self._stop_requested.is_set() and not budget_reached:
                self._consumer.resume([TopicPartition(item.topic, item.partition)])
                logger.debug("Partition resumed: %s[%d]", item.topic, item.partition)

    def _refresh_lag_on_owner_thread(self) -> None:
        """Measure consumer lag from Kafka watermarks and committed offsets safely."""
        if self._consumer is None:
            return
        with self._partition_lock:
            owned = [TopicPartition(t, p) for (t, p) in sorted(self._owned_partitions)]
        if not owned:
            return
        try:
            committed = self._consumer.committed(owned, timeout=1.0)
            total_lag = 0
            for tp in committed:
                _low, high = self._consumer.get_watermark_offsets(
                    TopicPartition(tp.topic, tp.partition), timeout=1.0, cached=False
                )
                if high >= 0 and tp.offset >= 0:
                    total_lag += max(0, high - tp.offset)
            self._last_measured_lag = total_lag
        except Exception:
            pass

    def _consumer_owner_loop(
        self,
        loop: asyncio.AbstractEventLoop,
        stop_event: asyncio.Event,
    ) -> None:
        """Dedicated thread owning Kafka polling, pause/resume, and offset commits."""
        assert self._consumer is not None
        self._consumer.subscribe(
            [self.source_topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )
        last_metrics_log = time.monotonic()

        try:
            while True:
                self._drain_completions()

                budget_reached = (
                    self.max_events > 0 and self._dispatched_count >= self.max_events
                )
                if (self._stop_requested.is_set() or budget_reached) and self._in_flight_count == 0:
                    break

                now = time.monotonic()
                WORKER_UPTIME_SECONDS.labels(service="ai-processor").set(
                    max(0.0, now - self._started_at)
                )
                WORKER_IN_FLIGHT_EVENTS.labels(service="ai-processor").set(self._in_flight_count)

                if self._circuit_paused_partitions and not self._stop_requested.is_set():
                    cb_snap = self._groq_service.get_circuit_breaker_snapshot()
                    if (
                        cb_snap.state != CircuitState.OPEN
                        or (
                            cb_snap.open_until_monotonic is not None
                            and now >= cb_snap.open_until_monotonic
                        )
                    ):
                        to_resume = [
                            TopicPartition(t, p)
                            for (t, p) in list(self._circuit_paused_partitions)
                            if (t, p) in self._owned_partitions
                        ]
                        self._circuit_paused_partitions.clear()
                        if to_resume:
                            self._consumer.resume(to_resume)
                            logger.info(
                                "Resumed %d partition(s) after AI circuit recovery.",
                                len(to_resume),
                            )

                if now - last_metrics_log >= self.metrics_interval_seconds:
                    self._refresh_lag_on_owner_thread()
                    self._log_metrics("Periodic stats")
                    last_metrics_log = now

                msg = self._consumer.poll(0.1)
                if msg is None:
                    continue

                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    self._fatal_error = f"Kafka consumer error: {err}"
                    self._stop_requested.set()
                    break

                # Enforce strict finite-event budget & global in-flight cap
                if self._stop_requested.is_set() or budget_reached:
                    continue
                if self._in_flight_count >= self.max_in_flight_events:
                    self._consumer.pause([TopicPartition(msg.topic(), msg.partition())])
                    continue

                # Pause partition to preserve per-partition ordering (max 1 in-flight/partition)
                self._consumer.pause([TopicPartition(msg.topic(), msg.partition())])
                logger.debug(
                    "Partition paused: %s[%d] for offset=%d",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )

                self._dispatched_count += 1
                self._in_flight_count += 1
                with self._metrics_lock:
                    self._total_received += 1

                coro = self._process_message(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    raw_value=msg.value(),
                    stop_event=stop_event,
                )
                fut = asyncio.run_coroutine_threadsafe(coro, loop)
                loop.call_soon_threadsafe(self._track_future_as_task, fut)

        finally:
            self._drain_completions()
            self._refresh_lag_on_owner_thread()
            if self._in_flight_count > 0:
                logger.warning(
                    "Shutdown completed with %d uncommitted in-flight event(s).",
                    self._in_flight_count,
                )
            self._consumer.close()

    def _track_future_as_task(self, _fut: Any) -> None:
        pass

    def get_metrics(self) -> WorkerMetrics:
        """Return current process-local worker metrics."""
        groq_metrics = self._groq_service.get_metrics()
        with self._metrics_lock:
            elapsed = max(0.0, time.monotonic() - self._started_at)
            avg_llm = (
                round(self._total_llm_latency_ms / self._analyzed_ok, 2)
                if self._analyzed_ok > 0
                else None
            )
            avg_e2e = (
                round(self._total_e2e_latency_ms / self._published_ok, 2)
                if self._published_ok > 0
                else None
            )
            throughput = round(self._committed_ok / elapsed, 3) if elapsed > 0 else 0.0
            return WorkerMetrics(
                total_events_received=self._total_received,
                successfully_analyzed_events=self._analyzed_ok,
                successfully_published_events=self._published_ok,
                dead_letter_events=self._dlq_ok,
                failed_processing_attempts=self._failed_attempts,
                retry_attempts=groq_metrics.retry_count,
                rate_limit_errors=groq_metrics.rate_limit_errors,
                in_flight_events=self._in_flight_count,
                committed_source_events=self._committed_ok,
                avg_llm_latency_ms=avg_llm,
                avg_end_to_end_latency_ms=avg_e2e,
                input_tokens=self._total_input_tokens,
                output_tokens=self._total_output_tokens,
                throughput_events_per_sec=throughput,
                consumer_lag=self._last_measured_lag,
                uptime_seconds=round(elapsed, 2),
            )

    def _log_metrics(self, label: str) -> None:
        m = self.get_metrics()
        logger.info(
            "%s (process-local) | received=%d analyzed=%d published=%d dlq=%d failed=%d "
            "retries=%d rate_limits=%d in_flight=%d committed=%d avg_llm_ms=%s avg_e2e_ms=%s "
            "in_tok=%d out_tok=%d throughput=%.3f/s lag=%s uptime=%.2fs",
            label,
            m.total_events_received,
            m.successfully_analyzed_events,
            m.successfully_published_events,
            m.dead_letter_events,
            m.failed_processing_attempts,
            m.retry_attempts,
            m.rate_limit_errors,
            m.in_flight_events,
            m.committed_source_events,
            m.avg_llm_latency_ms,
            m.avg_end_to_end_latency_ms,
            m.input_tokens,
            m.output_tokens,
            m.throughput_events_per_sec,
            m.consumer_lag,
            m.uptime_seconds,
        )

    async def run_async(self) -> WorkerMetrics:
        """Start GroqService, Kafka owner thread, and run until done or Ctrl+C."""
        self._started_at = time.monotonic()
        self._stop_requested.clear()
        self._fatal_error = None
        stop_event = asyncio.Event()

        if self._owns_groq:
            self._groq_service.startup()
        self._init_kafka_clients()
        if self._enable_metrics_server:
            self._metrics_server = WorkerMetricsServer(port=self._metrics_port)
            self._metrics_server.start()

        logger.info(
            "Starting AIStreamProcessor source=%s output=%s dlq=%s group_id=%s "
            "offset_reset=%s max_events=%s max_concurrent=%d max_rpm=%d max_in_flight=%d",
            self.source_topic,
            self.output_topic,
            self.dlq_topic,
            self.group_id,
            self.auto_offset_reset,
            self.max_events if self.max_events > 0 else "continuous",
            self.max_concurrent_events,
            self.max_requests_per_minute,
            self.max_in_flight_events,
        )

        loop = asyncio.get_running_loop()
        owner_thread = threading.Thread(
            target=self._consumer_owner_loop,
            args=(loop, stop_event),
            name="streamiq-ai-consumer-owner",
            daemon=True,
        )
        owner_thread.start()

        try:
            while owner_thread.is_alive():
                await asyncio.sleep(0.2)
        except (KeyboardInterrupt, asyncio.CancelledError):
            logger.info("Graceful shutdown requested; waiting for in-flight events...")
            self._stop_requested.set()
            stop_event.set()
        finally:
            self._stop_requested.set()
            stop_event.set()
            await asyncio.to_thread(owner_thread.join, self.shutdown_timeout_seconds)
            if self._output_producer is not None:
                await asyncio.to_thread(self._output_producer.flush, 5.0)
            if self._dlq_handler is not None:
                await asyncio.to_thread(self._dlq_handler.flush, 5.0)
            if self._owns_groq:
                await self._groq_service.shutdown()
            if self._metrics_server is not None:
                self._metrics_server.stop()
            self._log_metrics("Final summary")

        if self._fatal_error:
            raise RuntimeError(self._fatal_error)
        return self.get_metrics()

    def run(self) -> WorkerMetrics:
        """Synchronous entry point running the asyncio worker loop."""
        return asyncio.run(self.run_async())


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse and validate CLI arguments for the AI stream processor."""
    parser = argparse.ArgumentParser(
        description="Run the StreamIQ real-time Kafka AI stream processor.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=settings.AI_MAX_EVENTS,
        help="Finite number of events to finalize (0 = continuous).",
    )
    parser.add_argument(
        "--offset-reset",
        choices=("latest", "earliest"),
        default=settings.KAFKA_AI_AUTO_OFFSET_RESET,
        help="Consumer auto.offset.reset policy when no committed offset exists.",
    )
    parser.add_argument(
        "--group-id",
        type=str,
        default=settings.KAFKA_CONSUMER_GROUP,
        help="Kafka consumer group ID.",
    )
    parser.add_argument(
        "--max-concurrent",
        type=int,
        default=settings.AI_MAX_CONCURRENT_EVENTS,
        help="Maximum concurrent Groq inference requests.",
    )
    parser.add_argument(
        "--max-rpm",
        type=int,
        default=settings.AI_MAX_REQUESTS_PER_MINUTE,
        help="Maximum Groq inference requests per minute.",
    )
    parser.add_argument(
        "--max-in-flight",
        type=int,
        default=settings.AI_MAX_IN_FLIGHT_EVENTS,
        help="Maximum in-flight Kafka events across partitions.",
    )

    args = parser.parse_args(argv)
    if args.max_events < 0:
        parser.error("--max-events must be >= 0.")
    if not args.group_id.strip():
        parser.error("--group-id must be non-empty.")
    if args.max_concurrent <= 0 or args.max_rpm <= 0 or args.max_in_flight <= 0:
        parser.error("--max-concurrent, --max-rpm, and --max-in-flight must be > 0.")
    return args


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for the AI stream processor."""
    configure_logging()
    args = parse_args(argv)
    processor = AIStreamProcessor(
        group_id=args.group_id.strip(),
        auto_offset_reset=args.offset_reset,
        max_events=args.max_events,
        max_concurrent_events=args.max_concurrent,
        max_requests_per_minute=args.max_rpm,
        max_in_flight_events=args.max_in_flight,
    )
    try:
        processor.run()
        return 0
    except KeyboardInterrupt:
        logger.info("AIStreamProcessor stopped by user.")
        return 0
    except Exception:
        logger.exception("AIStreamProcessor stopped due to an error.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
