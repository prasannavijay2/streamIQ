"""Version 1 operational monitoring endpoints (consumer lag, workers, DLQ, services)."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request

from backend.app.services.lag_monitor import ConsumerLagMonitor
from backend.app.services.monitoring_service import MonitoringService

router = APIRouter(prefix="/monitoring", tags=["Monitoring"])


def get_monitoring_service(request: Request) -> MonitoringService:
    """Resolve MonitoringService backed by the process-wide ConsumerLagMonitor."""
    lag_monitor: ConsumerLagMonitor | None = getattr(request.app.state, "lag_monitor", None)
    return MonitoringService(lag_monitor=lag_monitor)


@router.get("/overview", summary="Operational monitoring overview")
async def monitoring_overview(
    service: Annotated[MonitoringService, Depends(get_monitoring_service)],
) -> dict[str, Any]:
    """Return cross-process worker availability, circuit breaker, lag, and DLQ summary."""
    return await service.get_overview()


@router.get("/consumer-lag", summary="Kafka consumer group lag snapshot")
async def monitoring_consumer_lag(request: Request) -> dict[str, Any]:
    """Return latest non-intrusive Kafka consumer lag across monitored StreamIQ groups."""
    lag_monitor: ConsumerLagMonitor | None = getattr(request.app.state, "lag_monitor", None)
    if lag_monitor is None:
        return {
            "stale": True,
            "last_collected_at": None,
            "error": "ConsumerLagMonitor is not initialized.",
            "groups": [],
        }
    snap = lag_monitor.get_snapshot()
    return {
        "stale": snap.stale,
        "last_collected_at": (
            snap.last_collected_at.isoformat() if snap.last_collected_at else None
        ),
        "error": snap.error,
        "groups": [
            {
                "group_id": g.group_id,
                "state": g.state,
                "active_members": g.active_members,
                "total_lag": g.total_lag,
                "has_unknown_offsets": g.has_unknown_offsets,
                "partitions": [
                    {
                        "topic": p.topic,
                        "partition": p.partition,
                        "committed_offset": p.committed_offset,
                        "end_offset": p.end_offset,
                        "lag": p.lag,
                    }
                    for p in g.partitions
                ],
            }
            for g in snap.groups
        ],
    }


@router.get("/services", summary="Prometheus scrape target statuses")
async def monitoring_services(
    service: Annotated[MonitoringService, Depends(get_monitoring_service)],
) -> dict[str, Any]:
    """Return Prometheus availability and scrape target health."""
    return await service.get_services()


@router.get("/ai-worker", summary="Standalone AI worker operational metrics")
async def monitoring_ai_worker(
    service: Annotated[MonitoringService, Depends(get_monitoring_service)],
) -> dict[str, Any]:
    """Return Prometheus-sourced operational metrics for the standalone AI worker."""
    return await service.get_ai_worker_metrics()


@router.get("/dlq", summary="Read-only DLQ metrics and recent messages")
async def monitoring_dlq(
    service: Annotated[MonitoringService, Depends(get_monitoring_service)],
    limit: int = Query(default=20, ge=1, le=100),
) -> dict[str, Any]:
    """Return DLQ publication count and recent read-only DLQ messages."""
    return await service.get_dlq_summary(limit=limit)
