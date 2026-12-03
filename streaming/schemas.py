"""Pydantic schemas and JSON serialization helpers for StreamIQ Kafka events."""

from datetime import datetime, timezone
import uuid
from typing import Annotated, Literal

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
)

NonEmptyStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
KeywordStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=60)]

SentimentType = Literal["positive", "negative", "neutral", "mixed"]
CategoryType = Literal[
    "payment",
    "technical_issue",
    "delivery",
    "customer_support",
    "account_access",
    "product_feedback",
    "refund",
    "general_inquiry",
    "security",
    "performance",
    "other",
]
PriorityType = Literal["low", "medium", "high", "critical"]
EmotionType = Literal[
    "happy",
    "angry",
    "frustrated",
    "disappointed",
    "concerned",
    "confused",
    "neutral",
    "other",
]
DepartmentType = Literal[
    "billing",
    "technical_support",
    "logistics",
    "customer_support",
    "security",
    "product",
    "account_support",
    "general",
]


class FeedbackEvent(BaseModel):
    """Validated synthetic customer feedback event for Kafka streaming."""

    model_config = ConfigDict(
        populate_by_name=True,
        str_strip_whitespace=True,
    )

    event_id: NonEmptyStr = Field(default_factory=lambda: str(uuid.uuid4()))
    customer_id: NonEmptyStr
    feedback: NonEmptyStr
    # Accept "channel" as an alias for compatibility with Phase 3 CLI test messages.
    source: NonEmptyStr = Field(
        validation_alias=AliasChoices("source", "channel"),
    )
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_timezone_aware(cls, value: datetime) -> datetime:
        """Require a timezone-aware datetime and normalize it to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)

    def to_json_bytes(self) -> bytes:
        """Serialize the event to UTF-8 encoded JSON bytes."""
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_json_bytes(cls, payload: bytes | str) -> "FeedbackEvent":
        """Deserialize and validate a FeedbackEvent from UTF-8 JSON bytes or str."""
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        return cls.model_validate_json(payload)


class AIAnalysis(BaseModel):
    """Structured intelligence extracted from customer feedback by the LLM."""

    model_config = ConfigDict(
        extra="forbid",
        str_strip_whitespace=True,
    )

    sentiment: SentimentType
    category: CategoryType
    priority: PriorityType
    emotion: EmotionType
    summary: Annotated[str, StringConstraints(strip_whitespace=True, min_length=5, max_length=500)]
    recommended_action: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=5, max_length=500)
    ]
    department: DepartmentType
    requires_escalation: bool
    keywords: Annotated[list[KeywordStr], Field(min_length=1, max_length=10)]


class AnalyzedFeedbackEvent(BaseModel):
    """Enriched feedback event combining original event, AIAnalysis, and metadata."""

    model_config = ConfigDict(extra="forbid")

    event_id: NonEmptyStr
    customer_id: NonEmptyStr
    feedback: NonEmptyStr
    source: NonEmptyStr
    event_timestamp: datetime
    analysis: AIAnalysis
    analysis_timestamp: datetime
    model_name: NonEmptyStr
    processing_latency_ms: float = Field(ge=0.0)
    prompt_version: NonEmptyStr
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    total_tokens: int | None = Field(default=None, ge=0)
    schema_version: str = "1.0"

    @field_validator("event_timestamp", "analysis_timestamp")
    @classmethod
    def ensure_timestamps_utc(cls, value: datetime) -> datetime:
        """Require timezone-aware timestamps and normalize to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)


FailureStageType = Literal[
    "deserialization",
    "validation",
    "ai_analysis",
    "publish",
    "storage_validation",
    "live_stream_validation",
]


class DeadLetterEvent(BaseModel):
    """Structured dead-letter record published to feedback-dlq for permanent failures."""

    model_config = ConfigDict(extra="forbid")

    failure_id: NonEmptyStr = Field(default_factory=lambda: str(uuid.uuid4()))
    event_id: str | None = None
    original_topic: NonEmptyStr
    original_partition: int = Field(ge=0)
    original_offset: int = Field(ge=0)
    consumer_group: str | None = None
    failure_stage: FailureStageType
    error_type: str | None = None
    error_code: NonEmptyStr
    error_message: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)
    ]
    retry_count: int = Field(default=0, ge=0)
    retryable: bool = False
    failure_timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    attempt_count: int = Field(ge=1)
    original_payload: str | None = Field(default=None, max_length=4000)
    schema_version: str = "1.1"

    @field_validator("failure_timestamp")
    @classmethod
    def ensure_dlq_timestamp_utc(cls, value: datetime) -> datetime:
        """Require timezone-aware failure timestamp and normalize to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("failure_timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)

    def to_json_bytes(self) -> bytes:
        """Serialize DeadLetterEvent to UTF-8 JSON bytes."""
        return self.model_dump_json().encode("utf-8")
