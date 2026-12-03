"""Cross-process observability service querying Prometheus and Kafka lag monitor."""

import asyncio
from datetime import datetime, timezone
import logging
from typing import Any

import httpx

from backend.app.core.config import settings
from backend.app.services.lag_monitor import ConsumerLagMonitor
from streaming.dlq_handler import inspect_dlq_messages

logger = logging.getLogger(__name__)


class MonitoringService:
    """Aggregates cross-process worker metrics from Prometheus without fabricating values."""

    def __init__(
        self,
        *,
        prometheus_url: str | None = None,
        lag_monitor: ConsumerLagMonitor | None = None,
        timeout_seconds: float = 2.5,
    ) -> None:
        self._prom_url = (prometheus_url or settings.PROMETHEUS_URL).rstrip("/")
        self._lag_monitor = lag_monitor
        self._timeout = timeout_seconds

    async def _query_prom(self, expr: str) -> float | None:
        """Execute an instant PromQL query; return scalar float or None when unavailable."""
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                resp = await client.get(
                    f"{self._prom_url}/api/v1/query",
                    params={"query": expr},
                )
                resp.raise_for_status()
                payload = resp.json()
            if payload.get("status") != "success":
                return None
            results = payload.get("data", {}).get("result", [])
            if not results:
                return None
            raw_val = results[0].get("value", [None, None])[1]
            if raw_val in (None, "NaN", "+Inf", "-Inf"):
                return None
            val = float(raw_val)
            return None if val != val else round(val, 4)  # guard NaN
        except Exception:
            return None

    async def _get_targets(self) -> tuple[bool, list[dict[str, Any]]]:
        """Fetch active Prometheus scrape targets."""
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                resp = await client.get(f"{self._prom_url}/api/v1/targets")
                resp.raise_for_status()
                payload = resp.json()
            if payload.get("status") != "success":
                return False, []
            active = payload.get("data", {}).get("activeTargets", [])
            targets = [
                {
                    "job": t.get("labels", {}).get("job", "unknown"),
                    "instance": t.get("labels", {}).get("instance", "unknown"),
                    "health": t.get("health", "unknown"),
                    "last_scrape": t.get("lastScrape"),
                    "last_error": t.get("lastError") or None,
                }
                for t in active
            ]
            return True, targets
        except Exception:
            return False, []

    @staticmethod
    def _decode_circuit_state(val: float | None) -> str:
        if val is None:
            return "unknown"
        code = int(round(val))
        return {0: "closed", 1: "half_open", 2: "open"}.get(code, "unknown")

    async def get_services(self) -> dict[str, Any]:
        """Return Prometheus reachability and per-target scrape statuses."""
        prom_available, targets = await self._get_targets()
        return {
            "prometheus_available": prom_available,
            "prometheus_url": self._prom_url,
            "grafana_url": settings.GRAFANA_URL,
            "targets": targets,
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }

    async def get_ai_worker_metrics(self) -> dict[str, Any]:
        """Query Prometheus for standalone AI worker metrics (never FastAPI-local)."""
        prom_ok, targets = await self._get_targets()
        ai_target = next((t for t in targets if t["job"] == "streamiq-ai-worker"), None)
        if not prom_ok:
            return {
                "status": "unavailable",
                "prometheus_available": False,
                "worker_available": False,
                "circuit_breaker_state": "unknown",
                "retry_count": None,
                "failure_count": None,
                "throughput_per_sec": None,
                "latency_ms": {"p50": None, "p95": None, "p99": None},
                "uptime_seconds": None,
                "collected_at": datetime.now(timezone.utc).isoformat(),
            }

        (
            cb_val,
            retries,
            failures,
            throughput,
            p50,
            p95,
            p99,
            uptime,
        ) = await asyncio.gather(
            self._query_prom('streamiq_circuit_breaker_state{service="ai-processor"}'),
            self._query_prom('sum(streamiq_ai_retries_total{service="ai-processor"})'),
            self._query_prom(
                'sum(streamiq_ai_processing_total{service="ai-processor",outcome!="success"})'
            ),
            self._query_prom(
                'sum(rate(streamiq_ai_processing_total{service="ai-processor"}[1m]))'
            ),
            self._query_prom(
                'histogram_quantile(0.50, sum(rate(streamiq_ai_inference_duration_seconds_bucket{service="ai-processor"}[5m])) by (le)) * 1000'
            ),
            self._query_prom(
                'histogram_quantile(0.95, sum(rate(streamiq_ai_inference_duration_seconds_bucket{service="ai-processor"}[5m])) by (le)) * 1000'
            ),
            self._query_prom(
                'histogram_quantile(0.99, sum(rate(streamiq_ai_inference_duration_seconds_bucket{service="ai-processor"}[5m])) by (le)) * 1000'
            ),
            self._query_prom('streamiq_worker_uptime_seconds{service="ai-processor"}'),
        )

        worker_up = ai_target is not None and ai_target["health"] == "up"
        return {
            "status": "healthy" if worker_up else "unavailable",
            "prometheus_available": True,
            "worker_available": worker_up,
            "circuit_breaker_state": self._decode_circuit_state(cb_val),
            "retry_count": int(retries) if retries is not None else None,
            "failure_count": int(failures) if failures is not None else None,
            "throughput_per_sec": throughput,
            "latency_ms": {
                "p50": round(p50, 2) if p50 is not None else None,
                "p95": round(p95, 2) if p95 is not None else None,
                "p99": round(p99, 2) if p99 is not None else None,
            },
            "uptime_seconds": round(uptime, 2) if uptime is not None else None,
            "collected_at": datetime.now(timezone.utc).isoformat(),
        }

    async def get_dlq_summary(self, limit: int = 20) -> dict[str, Any]:
        """Return DLQ metric counts and recent read-only DLQ records."""
        prom_dlq_count = await self._query_prom("sum(streamiq_dlq_published_total)")
        kafka_error: str | None = None
        items: list[dict[str, Any]] = []
        try:
            items = await asyncio.to_thread(inspect_dlq_messages, limit=limit)
        except Exception as exc:
            kafka_error = str(exc)

        return {
            "dlq_topic": settings.KAFKA_DLQ_TOPIC,
            "prometheus_published_total": int(prom_dlq_count) if prom_dlq_count is not None else None,
            "recent_count": len(items),
            "recent_items": items,
            "error": kafka_error,
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }

    async def get_overview(self) -> dict[str, Any]:
        """Combine Prometheus target status, AI worker metrics, DLQ, and consumer lag."""
        services, ai_worker, dlq_prom = await asyncio.gather(
            self.get_services(),
            self.get_ai_worker_metrics(),
            self._query_prom("sum(streamiq_dlq_published_total)"),
        )
        storage_target = next(
            (t for t in services["targets"] if t["job"] == "streamiq-storage-consumer"),
            None,
        )
        storage_up = storage_target is not None and storage_target["health"] == "up"
        lag_snap = self._lag_monitor.get_snapshot() if self._lag_monitor else None

        return {
            "prometheus_available": services["prometheus_available"],
            "grafana_url": settings.GRAFANA_URL,
            "services": {
                "prometheus": "healthy" if services["prometheus_available"] else "unavailable",
                "ai_worker": "healthy" if ai_worker["worker_available"] else "unavailable",
                "storage_consumer": "healthy" if storage_up else "unavailable",
            },
            "ai_worker": ai_worker,
            "dlq_published_total": int(dlq_prom) if dlq_prom is not None else None,
            "consumer_lag": (
                {
                    "stale": lag_snap.stale,
                    "last_collected_at": (
                        lag_snap.last_collected_at.isoformat()
                        if lag_snap.last_collected_at
                        else None
                    ),
                    "error": lag_snap.error,
                    "groups": [
                        {
                            "group_id": g.group_id,
                            "state": g.state,
                            "active_members": g.active_members,
                            "total_lag": g.total_lag,
                            "has_unknown_offsets": g.has_unknown_offsets,
                        }
                        for g in lag_snap.groups
                    ],
                }
                if lag_snap is not None
                else None
            ),
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }
