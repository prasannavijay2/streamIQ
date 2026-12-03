"""Centralized application configuration using pydantic-settings."""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Resolve project root (<repo>/backend/app/core/config.py -> <repo>/.env)
ROOT_DIR = Path(__file__).resolve().parents[3]
ENV_FILE = ROOT_DIR / ".env"


class Settings(BaseSettings):
    """Application settings loaded from environment variables and root .env."""

    model_config = SettingsConfigDict(
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Application
    APP_NAME: str = "StreamIQ API"
    APP_VERSION: str = "0.1.0"
    APP_ENV: str = "development"
    DEBUG: bool = True
    API_V1_PREFIX: str = "/api/v1"
    API_HOST: str = "127.0.0.1"
    API_PORT: int = 8000
    CORS_ORIGINS: list[str] = ["http://localhost:5173", "http://127.0.0.1:5173"]
    KAFKA_PUBLISH_TIMEOUT_SECONDS: float = 10.0
    KAFKA_ADMIN_TIMEOUT_SECONDS: float = 5.0
    MAX_FEEDBACK_BATCH_SIZE: int = 100

    # Apache Kafka
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_RAW_TOPIC: str = "raw-feedback"
    KAFKA_PROCESSED_TOPIC: str = "analyzed-feedback"
    KAFKA_DLQ_TOPIC: str = "feedback-dlq"
    KAFKA_CONSUMER_GROUP: str = "ai-processing-group"

    # Groq LLM API
    AI_PROVIDER: Literal["groq", "mock"] = "groq"
    GROQ_API_KEY: str = ""
    GROQ_MODEL: str = "openai/gpt-oss-20b"
    GROQ_TEMPERATURE: float = 0.1
    GROQ_MAX_TOKENS: int = 1024
    GROQ_TIMEOUT_SECONDS: float = 30.0
    GROQ_MAX_RETRIES: int = 3
    GROQ_MAX_CONCURRENT_REQUESTS: int = 2
    GROQ_RESPONSE_MODE: str = "json_schema"
    GROQ_MAX_BATCH_SIZE: int = 10

    # PostgreSQL
    POSTGRES_DB: str = "streamiq"
    POSTGRES_USER: str = "streamiq"
    POSTGRES_PASSWORD: str = "streamiq_dev"
    POSTGRES_PORT: int = 5432
    DATABASE_URL: str = "postgresql+psycopg://streamiq:streamiq_dev@127.0.0.1:5432/streamiq"
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 5
    DB_POOL_TIMEOUT_SECONDS: int = 30
    DB_CONNECT_TIMEOUT_SECONDS: int = 5
    DB_ECHO: bool = False

    # Storage Consumer (Phase 9)
    KAFKA_STORAGE_CONSUMER_GROUP: str = "streamiq-storage-group"
    KAFKA_STORAGE_AUTO_OFFSET_RESET: str = "earliest"
    STORAGE_MAX_EVENTS: int = 0

    # WebSocket & Live Streaming (Phase 10)
    WEBSOCKET_ENABLED: bool = True
    WEBSOCKET_MAX_CONNECTIONS: int = 50
    WEBSOCKET_HEARTBEAT_INTERVAL_SECONDS: float = 20.0
    WEBSOCKET_IDLE_TIMEOUT_SECONDS: float = 60.0
    WEBSOCKET_CLIENT_QUEUE_SIZE: int = 100
    WEBSOCKET_SEND_TIMEOUT_SECONDS: float = 5.0
    WEBSOCKET_MAX_MESSAGE_BYTES: int = 16384
    WEBSOCKET_ALLOWED_ORIGINS: str = (
        "http://localhost:5173,http://127.0.0.1:5173,"
        "http://localhost:8000,http://127.0.0.1:8000"
    )
    KAFKA_LIVE_CONSUMER_GROUP: str = "streamiq-dashboard-group"
    KAFKA_LIVE_AUTO_OFFSET_RESET: str = "latest"
    LIVE_STREAM_QUEUE_SIZE: int = 100
    LIVE_STREAM_METRICS_INTERVAL_SECONDS: float = 10.0

    @property
    def websocket_allowed_origins_list(self) -> list[str]:
        """Parse comma-separated allowed WebSocket origins."""
        return [
            origin.strip()
            for origin in self.WEBSOCKET_ALLOWED_ORIGINS.split(",")
            if origin.strip()
        ]

    # Synthetic Data Generator
    GENERATOR_INTERVAL_SECONDS: float = 2.0
    GENERATOR_MIN_INTERVAL_SECONDS: float = 0.5
    GENERATOR_MAX_INTERVAL_SECONDS: float = 3.0
    GENERATOR_CUSTOMER_POOL_SIZE: int = 100
    GENERATOR_MODE: str = "fixed"

    # AI Stream Processing Worker (Phase 8)
    KAFKA_AI_AUTO_OFFSET_RESET: str = "latest"
    AI_MAX_CONCURRENT_EVENTS: int = 2
    AI_MAX_REQUESTS_PER_MINUTE: int = 10
    AI_MAX_IN_FLIGHT_EVENTS: int = 3
    AI_SHUTDOWN_TIMEOUT_SECONDS: float = 30.0
    AI_METRICS_INTERVAL_SECONDS: float = 10.0
    AI_MAX_EVENTS: int = 0

    # Reliability, Retry, Circuit Breaker & Observability (Phase 12)
    # Reuse GROQ_MAX_RETRIES (retries after initial attempt; total attempts = 1 + GROQ_MAX_RETRIES).
    RETRY_BASE_DELAY_SECONDS: float = Field(default=1.0, gt=0.0)
    RETRY_MAX_DELAY_SECONDS: float = Field(default=30.0, gt=0.0)
    RETRY_MAX_ELAPSED_SECONDS: float = Field(default=120.0, gt=0.0)
    CIRCUIT_BREAKER_FAILURE_THRESHOLD: int = Field(default=5, ge=1)
    CIRCUIT_BREAKER_RECOVERY_TIMEOUT_SECONDS: float = Field(default=30.0, gt=0.0)
    CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS: int = Field(default=1, ge=1)
    METRICS_ENABLED: bool = True
    METRICS_HOST: str = "0.0.0.0"
    AI_METRICS_PORT: int = Field(default=9101, ge=1, le=65535)
    STORAGE_METRICS_PORT: int = Field(default=9102, ge=1, le=65535)
    CONSUMER_LAG_POLL_INTERVAL_SECONDS: float = Field(default=15.0, ge=1.0)
    PROMETHEUS_URL: str = "http://localhost:9090"
    GRAFANA_URL: str = "http://localhost:3000"
    GRAFANA_ADMIN_USER: str = "admin"
    GRAFANA_ADMIN_PASSWORD: str = "streamiq_grafana_dev"
    LOG_FORMAT: Literal["text", "json"] = "text"

    @model_validator(mode="after")
    def validate_reliability_settings(self) -> "Settings":
        """Ensure retry delay bounds and worker metric ports do not conflict."""
        if self.RETRY_MAX_DELAY_SECONDS < self.RETRY_BASE_DELAY_SECONDS:
            raise ValueError("RETRY_MAX_DELAY_SECONDS must be >= RETRY_BASE_DELAY_SECONDS.")
        if self.AI_METRICS_PORT == self.STORAGE_METRICS_PORT:
            raise ValueError("AI_METRICS_PORT and STORAGE_METRICS_PORT must be distinct.")
        return self


@lru_cache
def get_settings() -> Settings:
    """Return cached application settings instance."""
    return Settings()


settings = get_settings()
