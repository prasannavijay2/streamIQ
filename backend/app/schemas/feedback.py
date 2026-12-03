"""Pydantic request and response schemas for feedback endpoints."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

FeedbackSource = Literal["website", "mobile_app", "email", "support_chat"]
NonEmptyCustomerId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
NonEmptyFeedback = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=5000)]


class FeedbackCreateRequest(BaseModel):
    """Request payload for submitting a single synthetic customer feedback event."""

    model_config = ConfigDict(str_strip_whitespace=True)

    customer_id: NonEmptyCustomerId
    feedback: NonEmptyFeedback
    source: FeedbackSource


class FeedbackBatchRequest(BaseModel):
    """Request payload for submitting a batch of up to 100 feedback events."""

    events: list[FeedbackCreateRequest] = Field(..., min_length=1, max_length=100)


class FeedbackPublishResponse(BaseModel):
    """Response returned after broker-confirmed Kafka acceptance of a feedback event."""

    event_id: str
    customer_id: str
    source: FeedbackSource
    timestamp: datetime
    topic: str
    partition: int
    offset: int
    status: Literal["accepted"] = "accepted"
    message: str = (
        "Event accepted by Kafka for downstream processing; "
        "AI analysis is not yet complete."
    )


class BatchItemResult(BaseModel):
    """Individual delivery outcome for one event in a batch publish request."""

    index: int
    event_id: str
    customer_id: str
    outcome: Literal["delivered", "failed", "unknown"]
    topic: str | None = None
    partition: int | None = None
    offset: int | None = None
    error: str | None = None


class FeedbackBatchResponse(BaseModel):
    """Aggregate and per-event delivery results for a non-atomic batch publish."""

    total: int
    delivered_count: int
    failed_count: int
    unknown_count: int
    atomic: bool = False
    results: list[BatchItemResult]


class StoredFeedbackItem(BaseModel):
    """Complete persisted AI-analyzed feedback record from PostgreSQL."""

    model_config = ConfigDict(from_attributes=True)

    event_id: str
    customer_id: str
    feedback: str
    source: str
    event_timestamp: datetime
    sentiment: str
    category: str
    priority: str
    emotion: str
    summary: str
    recommended_action: str
    department: str
    requires_escalation: bool
    keywords: list[str]
    model_name: str
    processing_latency_ms: float
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    prompt_version: str
    schema_version: str
    analyzed_at: datetime
    created_at: datetime
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int


class PaginatedFeedbackResponse(BaseModel):
    """Paginated list of stored analyzed feedback records."""

    items: list[StoredFeedbackItem]
    page: int
    page_size: int
    total_records: int
    total_pages: int
    has_next: bool
    has_previous: bool
