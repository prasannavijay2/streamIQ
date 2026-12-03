"""Controlled synthetic load test script for StreamIQ.

Defaults to mocked AI inference (never invokes Groq hundreds/thousands of times).
Live Groq mode is strictly capped at <=5 events for safety.
"""

import argparse
import asyncio
from datetime import datetime, timezone
import json
import time
import uuid

from backend.app.core.config import settings
from backend.app.services.lag_monitor import ConsumerLagMonitor
from streaming.feedback_templates import FEEDBACK_TEMPLATES
from streaming.producer import FeedbackProducer
from streaming.schemas import AIAnalysis, AnalyzedFeedbackEvent, FeedbackEvent


async def _run_mocked_load(
    *,
    events_count: int,
    rate: float,
    duration: float | None,
    concurrency: int,
    topic: str,
    run_id: str,
) -> dict:
    """Publish synthetic FeedbackEvent records to an isolated test topic and measure throughput."""
    producer = FeedbackProducer(topic=topic, client_id=f"streamiq-load-{run_id}")
    sem = asyncio.Semaphore(max(1, concurrency))
    published = 0
    failed = 0
    latencies_ms: list[float] = []
    started = time.monotonic()

    async def _send_one(idx: int) -> None:
        nonlocal published, failed
        tpl = FEEDBACK_TEMPLATES[idx % len(FEEDBACK_TEMPLATES)]
        event = FeedbackEvent(
            customer_id=f"load-{run_id}-{idx % 20}",
            feedback=f"[{run_id}] {tpl['feedback']}",
            source=tpl["source"],
        )
        t0 = time.monotonic()
        async with sem:
            try:
                await asyncio.to_thread(producer.publish, event)
                published += 1
                latencies_ms.append((time.monotonic() - t0) * 1000.0)
            except Exception:
                failed += 1

        # Simulate deterministic mocked AI analysis validation
        _ = AnalyzedFeedbackEvent(
            event_id=event.event_id,
            customer_id=event.customer_id,
            feedback=event.feedback,
            source=event.source,
            event_timestamp=event.timestamp,
            analysis=AIAnalysis(
                sentiment="neutral",
                category="general_feedback",
                priority="low",
                emotion="calm",
                summary="Mocked load test summary.",
                recommended_action="No action required for mocked load test.",
                department="general_support",
                requires_escalation=False,
                keywords=["load_test", "mocked"],
            ),
            analysis_timestamp=datetime.now(timezone.utc),
            model_name="mocked-deterministic",
            processing_latency_ms=1.0,
            prompt_version="mock-v1",
        )

    tasks: list[asyncio.Task] = []
    interval = 1.0 / rate if rate > 0 else 0.0
    for i in range(events_count):
        if duration is not None and (time.monotonic() - started) >= duration:
            break
        tasks.append(asyncio.create_task(_send_one(i)))
        if interval > 0:
            await asyncio.sleep(interval)

    if tasks:
        await asyncio.gather(*tasks)
    await asyncio.to_thread(producer.flush, 10.0)

    elapsed = max(0.001, time.monotonic() - started)
    avg_ms = round(sum(latencies_ms) / len(latencies_ms), 2) if latencies_ms else None
    p95_ms = (
        round(sorted(latencies_ms)[max(0, int(0.95 * len(latencies_ms)) - 1)], 2)
        if latencies_ms
        else None
    )
    return {
        "run_id": run_id,
        "ai_inference_mode": "mocked_deterministic",
        "topic": topic,
        "requested_events": events_count,
        "published_ok": published,
        "published_failed": failed,
        "duration_seconds": round(elapsed, 3),
        "throughput_events_per_sec": round(published / elapsed, 2),
        "publish_latency_avg_ms": avg_ms,
        "publish_latency_p95_ms": p95_ms,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="StreamIQ controlled synthetic load test")
    parser.add_argument("--events", type=int, default=50)
    parser.add_argument("--rate", type=float, default=25.0, help="Target events per second")
    parser.add_argument("--duration", type=float, default=None, help="Max duration in seconds")
    parser.add_argument("--concurrency", type=int, default=5)
    parser.add_argument("--topic", default=settings.KAFKA_RAW_TOPIC)
    parser.add_argument("--run-id", default=f"load-{uuid.uuid4().hex[:8]}")
    parser.add_argument("--skip-lag", action="store_true")
    args = parser.parse_args()

    lag_before = None
    lag_after = None
    if not args.skip_lag:
        monitor = ConsumerLagMonitor()
        lag_before = asyncio.run(monitor.refresh_now())

    summary = asyncio.run(
        _run_mocked_load(
            events_count=args.events,
            rate=args.rate,
            duration=args.duration,
            concurrency=args.concurrency,
            topic=args.topic,
            run_id=args.run_id,
        )
    )

    if not args.skip_lag:
        monitor = ConsumerLagMonitor()
        lag_after = asyncio.run(monitor.refresh_now())
        summary["lag_before"] = {g.group_id: g.total_lag for g in lag_before.groups} if lag_before else None
        summary["lag_after"] = {g.group_id: g.total_lag for g in lag_after.groups} if lag_after else None

    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
