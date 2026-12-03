"""Dead-letter queue (DLQ) handler, read-only inspector, and dry-run selective replay CLI."""

import argparse
import json
import logging
import uuid
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from backend.app.core.logging import configure_logging, sanitize_log_text
from backend.app.core.metrics import DLQ_PUBLISHED_TOTAL
from streaming.kafka_config import (
    get_bootstrap_servers,
    get_dlq_topic,
    get_producer_config,
    get_raw_topic,
)
from streaming.schemas import DeadLetterEvent, FailureStageType, FeedbackEvent

logger = logging.getLogger(__name__)


def sanitize_text(value: str, max_length: int) -> str:
    """Redact potential API tokens/credentials and bound string length for safe DLQ storage."""
    cleaned = sanitize_log_text(value).strip()
    if len(cleaned) > max_length:
        return cleaned[: max(0, max_length - 3)] + "..."
    return cleaned or "unknown"


class DeadLetterHandler:
    """Publishes validated DeadLetterEvent records to feedback-dlq with confirmation."""

    def __init__(
        self,
        dlq_topic: str | None = None,
        producer: Producer | None = None,
        service_name: str = "streamiq-worker",
    ) -> None:
        self.dlq_topic = dlq_topic or get_dlq_topic()
        self.service_name = service_name
        self._producer = producer or Producer(
            get_producer_config(client_id="streamiq-dlq-producer")
        )

    def publish_dlq(
        self,
        *,
        original_topic: str,
        original_partition: int,
        original_offset: int,
        failure_stage: FailureStageType,
        error_code: str,
        error_message: str,
        attempt_count: int = 1,
        retry_count: int | None = None,
        retryable: bool = False,
        consumer_group: str | None = None,
        error_type: str | None = None,
        event_id: str | None = None,
        raw_payload: bytes | str | None = None,
        timeout: float = 10.0,
    ) -> DeadLetterEvent:
        """Build, publish, and await broker confirmation for a DeadLetterEvent."""
        if original_topic == self.dlq_topic:
            raise ValueError("Refusing to publish a DLQ message originating from the DLQ topic.")

        payload_preview: str | None = None
        if isinstance(raw_payload, bytes):
            payload_preview = sanitize_text(
                raw_payload.decode("utf-8", errors="replace"), max_length=2000
            )
        elif isinstance(raw_payload, str):
            payload_preview = sanitize_text(raw_payload, max_length=2000)

        resolved_retries = max(0, attempt_count - 1) if retry_count is None else max(0, retry_count)
        dlq_event = DeadLetterEvent(
            failure_id=str(uuid.uuid4()),
            event_id=event_id,
            original_topic=original_topic,
            original_partition=original_partition,
            original_offset=original_offset,
            consumer_group=consumer_group,
            failure_stage=failure_stage,
            error_type=error_type,
            error_code=error_code,
            error_message=sanitize_text(error_message, max_length=500),
            retry_count=resolved_retries,
            retryable=retryable,
            attempt_count=max(1, attempt_count),
            original_payload=payload_preview,
        )

        delivery_state: dict[str, Any] = {"done": False, "error": None, "msg": None}

        def _on_delivery(err: Any, msg: Any) -> None:
            delivery_state["done"] = True
            delivery_state["error"] = err
            delivery_state["msg"] = msg

        key_bytes = (
            event_id.encode("utf-8")
            if event_id
            else f"{original_topic}:{original_partition}:{original_offset}".encode("utf-8")
        )
        self._producer.produce(
            topic=self.dlq_topic,
            key=key_bytes,
            value=dlq_event.to_json_bytes(),
            on_delivery=_on_delivery,
        )
        remaining = self._producer.flush(timeout)
        if remaining > 0 or not delivery_state["done"]:
            raise RuntimeError("Timed out waiting for DLQ broker confirmation.")
        if delivery_state["error"] is not None:
            raise RuntimeError(f"DLQ delivery failed: {delivery_state['error']}")

        DLQ_PUBLISHED_TOTAL.labels(
            service=self.service_name,
            stage=failure_stage,
            error_code=error_code,
        ).inc()

        msg = delivery_state["msg"]
        logger.warning(
            "Published DLQ failure_id=%s event_id=%s source=%s[%d]@%d stage=%s error_code=%s dlq_topic=%s dlq_partition=%s dlq_offset=%s",
            dlq_event.failure_id,
            event_id or "unknown",
            original_topic,
            original_partition,
            original_offset,
            failure_stage,
            error_code,
            msg.topic() if msg else self.dlq_topic,
            msg.partition() if msg else -1,
            msg.offset() if msg else -1,
        )
        return dlq_event

    def flush(self, timeout: float = 5.0) -> int:
        """Flush any buffered DLQ messages."""
        return self._producer.flush(timeout)


def inspect_dlq_messages(
    *,
    dlq_topic: str | None = None,
    limit: int = 20,
    timeout_seconds: float = 3.0,
) -> list[dict[str, Any]]:
    """Read-only inspection of recent DLQ messages without modifying consumer offsets."""
    topic = dlq_topic or get_dlq_topic()
    consumer = Consumer(
        {
            "bootstrap.servers": get_bootstrap_servers(),
            "group.id": f"streamiq-dlq-inspector-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "broker.address.family": "v4",
        }
    )
    records: list[dict[str, Any]] = []
    try:
        metadata = consumer.list_topics(topic=topic, timeout=timeout_seconds)
        topic_meta = metadata.topics.get(topic)
        if topic_meta is None or topic_meta.error is not None:
            return records

        tps: list[TopicPartition] = []
        for pid in sorted(topic_meta.partitions.keys()):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, pid), timeout=timeout_seconds
            )
            if high > low:
                start_offset = max(low, high - max(1, limit))
                tps.append(TopicPartition(topic, pid, start_offset))

        if not tps:
            return records

        consumer.assign(tps)
        empty_polls = 0
        while len(records) < limit and empty_polls < 3:
            msg = consumer.poll(timeout=0.5)
            if msg is None:
                empty_polls += 1
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    empty_polls += 1
                    continue
                break
            empty_polls = 0
            raw = msg.value()
            try:
                parsed = json.loads(raw.decode("utf-8", errors="replace")) if raw else {}
            except json.JSONDecodeError:
                parsed = {"raw_preview": sanitize_text(str(raw), 500)}
            records.append(
                {
                    "dlq_partition": msg.partition(),
                    "dlq_offset": msg.offset(),
                    **parsed,
                }
            )
        return records[-limit:]
    finally:
        consumer.close()


def replay_dlq_event(
    *,
    event_id: str | None = None,
    failure_id: str | None = None,
    execute: bool = False,
    dlq_topic: str | None = None,
    target_topic: str | None = None,
) -> dict[str, Any]:
    """Selectively replay a single DLQ event (dry-run by default; requires explicit ID).

    Warning: Replaying an event to `raw-feedback` may trigger duplicate Groq LLM
    inference if the event was previously analyzed before a downstream failure.
    """
    if not event_id and not failure_id:
        raise ValueError("Explicit --event-id or --failure-id is required for selective DLQ replay.")

    records = inspect_dlq_messages(dlq_topic=dlq_topic, limit=200)
    match = next(
        (
            r
            for r in records
            if (event_id and r.get("event_id") == event_id)
            or (failure_id and r.get("failure_id") == failure_id)
        ),
        None,
    )
    if match is None:
        return {"found": False, "executed": False, "message": "Matching DLQ record not found."}

    raw_payload = match.get("original_payload")
    if not raw_payload:
        return {
            "found": True,
            "executed": False,
            "message": "DLQ record has no original_payload to replay.",
        }

    # Validate payload against FeedbackEvent before replaying
    event = FeedbackEvent.from_json_bytes(raw_payload)
    destination = target_topic or get_raw_topic()
    if not execute:
        return {
            "found": True,
            "executed": False,
            "dry_run": True,
            "event_id": event.event_id,
            "target_topic": destination,
            "message": "Dry-run succeeded. Re-run with --execute to publish to Kafka (may trigger duplicate Groq inference).",
        }

    producer = Producer(get_producer_config(client_id="streamiq-dlq-replay"))
    delivery: dict[str, Any] = {"done": False, "error": None}

    def _cb(err: Any, msg: Any) -> None:
        delivery["done"] = True
        delivery["error"] = err

    producer.produce(
        topic=destination,
        key=event.customer_id.encode("utf-8"),
        value=event.to_json_bytes(),
        on_delivery=_cb,
    )
    remaining = producer.flush(10.0)
    if remaining > 0 or not delivery["done"] or delivery["error"] is not None:
        raise RuntimeError(f"Selective replay delivery failed: {delivery['error']}")

    return {
        "found": True,
        "executed": True,
        "dry_run": False,
        "event_id": event.event_id,
        "target_topic": destination,
        "message": "Selective replay published to Kafka.",
    }


def _main() -> None:
    configure_logging("streamiq-dlq-cli")
    parser = argparse.ArgumentParser(description="StreamIQ DLQ inspection and selective replay CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    inspect_p = sub.add_parser("inspect", help="Read-only inspection of DLQ messages")
    inspect_p.add_argument("--limit", type=int, default=20)

    replay_p = sub.add_parser("replay", help="Selective DLQ replay (dry-run by default)")
    replay_p.add_argument("--event-id", default=None)
    replay_p.add_argument("--failure-id", default=None)
    replay_p.add_argument("--execute", action="store_true", help="Actually publish to raw-feedback")

    args = parser.parse_args()
    if args.command == "inspect":
        items = inspect_dlq_messages(limit=args.limit)
        print(json.dumps({"count": len(items), "items": items}, indent=2, default=str))
    elif args.command == "replay":
        result = replay_dlq_event(
            event_id=args.event_id,
            failure_id=args.failure_id,
            execute=args.execute,
        )
        print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    _main()
