"""Reusable Apache Kafka configuration helpers for StreamIQ producers and consumers."""

import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / ".env")

DEFAULT_DEMO_CONSUMER_GROUP = "streamiq-demo-consumer-group"


def get_bootstrap_servers() -> str:
    """Return Kafka bootstrap servers from environment configuration."""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def get_raw_topic() -> str:
    """Return the raw feedback Kafka topic name."""
    return os.getenv("KAFKA_RAW_TOPIC", "raw-feedback")


def get_processed_topic() -> str:
    """Return the analyzed feedback Kafka topic name."""
    return os.getenv("KAFKA_PROCESSED_TOPIC", "analyzed-feedback")


def get_dlq_topic() -> str:
    """Return the dead-letter queue Kafka topic name."""
    return os.getenv("KAFKA_DLQ_TOPIC", "feedback-dlq")


def get_ai_consumer_config(
    group_id: str | None = None,
    auto_offset_reset: str | None = None,
    client_id: str = "streamiq-ai-processor",
    bootstrap_servers: str | None = None,
) -> dict[str, Any]:
    """Build manual-commit confluent-kafka Consumer config for AI stream processing.

    Note: `auto.offset.reset` applies only when no valid committed offset exists for
    the consumer group. `max.poll.interval.ms` is set to 300000 ms (5 minutes) so
    long-running LLM calls do not trigger false group rebalances as long as the
    dedicated consumer owner thread continues polling regularly.
    """
    return {
        "bootstrap.servers": bootstrap_servers or get_bootstrap_servers(),
        "group.id": group_id or os.getenv("KAFKA_CONSUMER_GROUP", "ai-processing-group"),
        "client.id": client_id,
        "auto.offset.reset": auto_offset_reset
        or os.getenv("KAFKA_AI_AUTO_OFFSET_RESET", "latest"),
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "max.poll.interval.ms": 300000,
        "broker.address.family": "v4",
    }


def get_storage_consumer_config(
    group_id: str | None = None,
    auto_offset_reset: str | None = None,
    client_id: str = "streamiq-storage-consumer",
    bootstrap_servers: str | None = None,
) -> dict[str, Any]:
    """Build manual-commit Consumer config for the PostgreSQL storage consumer."""
    return {
        "bootstrap.servers": bootstrap_servers or get_bootstrap_servers(),
        "group.id": group_id
        or os.getenv("KAFKA_STORAGE_CONSUMER_GROUP", "streamiq-storage-group"),
        "client.id": client_id,
        "auto.offset.reset": auto_offset_reset
        or os.getenv("KAFKA_STORAGE_AUTO_OFFSET_RESET", "earliest"),
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "broker.address.family": "v4",
    }


def get_live_consumer_config(
    group_id: str | None = None,
    auto_offset_reset: str | None = None,
    client_id: str = "streamiq-live-dashboard-consumer",
    bootstrap_servers: str | None = None,
) -> dict[str, Any]:
    """Build manual-commit Consumer config for the FastAPI live WebSocket consumer."""
    return {
        "bootstrap.servers": bootstrap_servers or get_bootstrap_servers(),
        "group.id": group_id
        or os.getenv("KAFKA_LIVE_CONSUMER_GROUP", "streamiq-dashboard-group"),
        "client.id": client_id,
        "auto.offset.reset": auto_offset_reset
        or os.getenv("KAFKA_LIVE_AUTO_OFFSET_RESET", "latest"),
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "broker.address.family": "v4",
    }


def get_generator_defaults() -> dict[str, Any]:
    """Return synthetic data generator defaults from root .env configuration."""
    return {
        "mode": os.getenv("GENERATOR_MODE", "fixed").strip().lower(),
        "interval": float(os.getenv("GENERATOR_INTERVAL_SECONDS", "2")),
        "min_interval": float(os.getenv("GENERATOR_MIN_INTERVAL_SECONDS", "0.5")),
        "max_interval": float(os.getenv("GENERATOR_MAX_INTERVAL_SECONDS", "3")),
        "customer_pool_size": int(os.getenv("GENERATOR_CUSTOMER_POOL_SIZE", "100")),
    }


def get_producer_config(
    client_id: str = "streamiq-feedback-producer",
    bootstrap_servers: str | None = None,
) -> dict[str, Any]:
    """Build idempotent confluent-kafka Producer configuration."""
    return {
        "bootstrap.servers": bootstrap_servers or get_bootstrap_servers(),
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
        "compression.type": "snappy",
        # Force IPv4 so localhost resolves reliably to 127.0.0.1 on Windows Docker Desktop.
        "broker.address.family": "v4",
    }


def get_consumer_config(
    group_id: str = DEFAULT_DEMO_CONSUMER_GROUP,
    client_id: str = "streamiq-feedback-consumer",
    bootstrap_servers: str | None = None,
) -> dict[str, Any]:
    """Build manual-commit confluent-kafka Consumer configuration."""
    return {
        "bootstrap.servers": bootstrap_servers or get_bootstrap_servers(),
        "group.id": group_id,
        "client.id": client_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "broker.address.family": "v4",
    }
