"""Pydantic response schemas for Kafka health, topics, and producer metrics."""

from typing import Literal

from pydantic import BaseModel


class KafkaHealthResponse(BaseModel):
    """Kafka broker connectivity status."""

    status: Literal["healthy", "unhealthy"]
    kafka_available: bool
    broker_count: int
    broker_ids: list[int]
    message: str


class KafkaPartitionInfo(BaseModel):
    """Metadata for a single Kafka topic partition."""

    partition_id: int
    leader: int
    replicas: list[int]
    isrs: list[int]


class KafkaTopicInfo(BaseModel):
    """Metadata for a single StreamIQ Kafka topic."""

    name: str
    partition_count: int
    replication_factor: int
    partitions: list[KafkaPartitionInfo]


class KafkaTopicResponse(BaseModel):
    """Response containing metadata for StreamIQ Kafka topics."""

    topics: list[KafkaTopicInfo]


class KafkaMetricsResponse(BaseModel):
    """Process-local FastAPI Kafka producer metrics."""

    scope: str = "process_local_fastapi_producer"
    note: str = (
        "Metrics reflect only this FastAPI process's producer and do not "
        "represent the Kafka cluster or external data generators."
    )
    kafka_initialized: bool
    uptime_seconds: float
    total_publish_attempts: int
    confirmed_deliveries: int
    confirmed_failures: int
    unknown_outcomes: int
    pending_deliveries: int
    avg_confirmed_latency_ms: float | None = None
