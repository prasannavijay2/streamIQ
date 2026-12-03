"""Non-intrusive Kafka consumer lag monitoring service using AdminClient & watermark APIs."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
import threading
from typing import Any

from confluent_kafka import Consumer, OFFSET_INVALID, TopicPartition
from confluent_kafka.admin import AdminClient

from backend.app.core.config import settings
from backend.app.core.metrics import (
    KAFKA_CONSUMER_GROUP_TOTAL_LAG,
    KAFKA_CONSUMER_LAG,
    KAFKA_CONSUMER_LAG_COLLECTION_ERRORS_TOTAL,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PartitionLagInfo:
    """Lag details for a single topic-partition."""

    topic: str
    partition: int
    committed_offset: int | None
    end_offset: int | None
    lag: int | None


@dataclass(frozen=True)
class ConsumerGroupLagInfo:
    """Lag and membership status for one Kafka consumer group."""

    group_id: str
    state: str
    active_members: int
    total_lag: int | None
    has_unknown_offsets: bool
    partitions: list[PartitionLagInfo] = field(default_factory=list)


@dataclass(frozen=True)
class ConsumerLagSnapshot:
    """Point-in-time snapshot across all monitored StreamIQ consumer groups."""

    groups: list[ConsumerGroupLagInfo]
    last_collected_at: datetime | None
    stale: bool
    error: str | None = None


class ConsumerLagMonitor:
    """Periodically collects consumer group lag without modifying offsets or assignments."""

    def __init__(
        self,
        *,
        bootstrap_servers: str | None = None,
        groups: list[str] | None = None,
        poll_interval_seconds: float | None = None,
        admin_timeout_seconds: float | None = None,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers or settings.KAFKA_BOOTSTRAP_SERVERS
        self._groups = groups or [
            settings.KAFKA_CONSUMER_GROUP,
            settings.KAFKA_STORAGE_CONSUMER_GROUP,
            settings.KAFKA_LIVE_CONSUMER_GROUP,
        ]
        self._poll_interval = (
            settings.CONSUMER_LAG_POLL_INTERVAL_SECONDS
            if poll_interval_seconds is None
            else poll_interval_seconds
        )
        self._timeout = (
            settings.KAFKA_ADMIN_TIMEOUT_SECONDS
            if admin_timeout_seconds is None
            else admin_timeout_seconds
        )
        self._lock = threading.Lock()
        self._snapshot: ConsumerLagSnapshot = ConsumerLagSnapshot(
            groups=[
                ConsumerGroupLagInfo(
                    group_id=g,
                    state="unknown",
                    active_members=0,
                    total_lag=None,
                    has_unknown_offsets=True,
                )
                for g in self._groups
            ],
            last_collected_at=None,
            stale=True,
            error="Not yet collected.",
        )
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    def start(self) -> None:
        """Start the background lag polling loop."""
        if self._task is not None:
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._poll_loop(), name="streamiq-lag-monitor")
        logger.info(
            "ConsumerLagMonitor started (interval=%.1fs groups=%s).",
            self._poll_interval,
            self._groups,
        )

    async def shutdown(self) -> None:
        """Stop the background lag polling loop cleanly."""
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        logger.info("ConsumerLagMonitor shut down.")

    async def _poll_loop(self) -> None:
        try:
            while not self._stop_event.is_set():
                await self.refresh_now()
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self._poll_interval)
                except asyncio.TimeoutError:
                    continue
        except asyncio.CancelledError:
            pass

    def get_snapshot(self) -> ConsumerLagSnapshot:
        """Return the latest cached lag snapshot (non-blocking)."""
        with self._lock:
            return self._snapshot

    async def refresh_now(self) -> ConsumerLagSnapshot:
        """Collect consumer lag in a worker thread without blocking the event loop."""
        try:
            groups = await asyncio.to_thread(self._collect_sync)
            snapshot = ConsumerLagSnapshot(
                groups=groups,
                last_collected_at=datetime.now(timezone.utc),
                stale=False,
                error=None,
            )
            with self._lock:
                self._snapshot = snapshot
            self._publish_prometheus(groups)
            return snapshot
        except Exception as exc:
            KAFKA_CONSUMER_LAG_COLLECTION_ERRORS_TOTAL.inc()
            logger.warning("Kafka consumer lag collection failed: %s", exc)
            with self._lock:
                self._snapshot = ConsumerLagSnapshot(
                    groups=self._snapshot.groups,
                    last_collected_at=self._snapshot.last_collected_at,
                    stale=True,
                    error=str(exc),
                )
                return self._snapshot

    def _publish_prometheus(self, groups: list[ConsumerGroupLagInfo]) -> None:
        for group in groups:
            if group.total_lag is not None:
                KAFKA_CONSUMER_GROUP_TOTAL_LAG.labels(group=group.group_id).set(group.total_lag)
            for part in group.partitions:
                if part.lag is not None:
                    KAFKA_CONSUMER_LAG.labels(
                        group=group.group_id,
                        topic=part.topic,
                        partition=str(part.partition),
                    ).set(part.lag)

    def _collect_sync(self) -> list[ConsumerGroupLagInfo]:
        """Query Kafka AdminClient and watermark offsets synchronously."""
        admin = AdminClient(
            {
                "bootstrap.servers": self._bootstrap_servers,
                "broker.address.family": "v4",
            }
        )
        watermark_consumer = Consumer(
            {
                "bootstrap.servers": self._bootstrap_servers,
                "group.id": "streamiq-lag-watermark-probe",
                "enable.auto.commit": False,
                "broker.address.family": "v4",
            }
        )
        try:
            desc_futures = admin.describe_consumer_groups(
                self._groups,
                request_timeout=self._timeout,
            )
            from confluent_kafka import ConsumerGroupTopicPartitions

            watermark_cache: dict[tuple[str, int], int | None] = {}
            results: list[ConsumerGroupLagInfo] = []

            for group_id in self._groups:
                offset_futures = admin.list_consumer_group_offsets(
                    [ConsumerGroupTopicPartitions(group_id)],
                    request_timeout=self._timeout,
                )
                state = "unknown"
                active_members = 0
                try:
                    desc = desc_futures[group_id].result(timeout=self._timeout)
                    raw_state = getattr(desc, "state", None)
                    state = (
                        raw_state.name.lower()
                        if hasattr(raw_state, "name")
                        else str(raw_state or "unknown").lower()
                    )
                    active_members = len(getattr(desc, "members", []) or [])
                except Exception:
                    state = "unknown"

                partitions_info: list[PartitionLagInfo] = []
                total_lag: int | None = None
                has_unknown = False

                try:
                    grp_offsets = offset_futures[group_id].result(timeout=self._timeout)
                    topic_parts = getattr(grp_offsets, "topic_partitions", []) or []
                    for tp in topic_parts:
                        key = (tp.topic, tp.partition)
                        if key not in watermark_cache:
                            try:
                                _low, high = watermark_consumer.get_watermark_offsets(
                                    TopicPartition(tp.topic, tp.partition),
                                    timeout=self._timeout,
                                    cached=False,
                                )
                                watermark_cache[key] = high if high >= 0 else None
                            except Exception:
                                watermark_cache[key] = None

                        end_offset = watermark_cache[key]
                        committed = (
                            tp.offset
                            if tp.offset is not None and tp.offset >= 0 and tp.offset != OFFSET_INVALID
                            else None
                        )
                        if committed is None or end_offset is None:
                            has_unknown = True
                            lag = None
                        else:
                            lag = max(0, end_offset - committed)
                            total_lag = (total_lag or 0) + lag

                        partitions_info.append(
                            PartitionLagInfo(
                                topic=tp.topic,
                                partition=tp.partition,
                                committed_offset=committed,
                                end_offset=end_offset,
                                lag=lag,
                            )
                        )
                except Exception:
                    has_unknown = True

                if not partitions_info:
                    has_unknown = True

                results.append(
                    ConsumerGroupLagInfo(
                        group_id=group_id,
                        state=state,
                        active_members=active_members,
                        total_lag=total_lag,
                        has_unknown_offsets=has_unknown,
                        partitions=sorted(
                            partitions_info, key=lambda p: (p.topic, p.partition)
                        ),
                    )
                )

            return results
        finally:
            watermark_consumer.close()
