"""Version 1 Kafka monitoring and metadata endpoints."""

from typing import Annotated

from fastapi import APIRouter, Depends

from backend.app.api.dependencies import get_kafka_service
from backend.app.schemas.kafka import (
    KafkaHealthResponse,
    KafkaMetricsResponse,
    KafkaTopicResponse,
)
from backend.app.services.kafka_service import KafkaService

router = APIRouter(prefix="/kafka", tags=["Kafka"])


@router.get(
    "/health",
    response_model=KafkaHealthResponse,
    summary="Check Kafka broker connectivity",
)
async def kafka_health(
    kafka_service: Annotated[KafkaService, Depends(get_kafka_service)],
) -> KafkaHealthResponse:
    """Verify Kafka cluster reachability using bounded AdminClient metadata lookup."""
    return await kafka_service.check_health()


@router.get(
    "/topics",
    response_model=KafkaTopicResponse,
    summary="Inspect StreamIQ Kafka topic metadata",
)
async def kafka_topics(
    kafka_service: Annotated[KafkaService, Depends(get_kafka_service)],
) -> KafkaTopicResponse:
    """Return partition, replication, and leader metadata for StreamIQ topics."""
    topics = await kafka_service.get_topics_metadata()
    return KafkaTopicResponse(topics=topics)


@router.get(
    "/metrics",
    response_model=KafkaMetricsResponse,
    summary="Retrieve process-local FastAPI Kafka producer metrics",
)
async def kafka_metrics(
    kafka_service: Annotated[KafkaService, Depends(get_kafka_service)],
) -> KafkaMetricsResponse:
    """Return producer counters local to this FastAPI process."""
    return kafka_service.get_metrics()
