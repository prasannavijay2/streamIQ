"""Pydantic response schemas for analytics and database health endpoints."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel


class AnalyticsOverviewResponse(BaseModel):
    """High-level business intelligence summary over persisted feedback."""

    total_analyzed: int
    positive_count: int
    negative_count: int
    neutral_count: int
    mixed_count: int
    positive_percentage: float
    negative_percentage: float
    high_priority_count: int
    critical_priority_count: int
    escalation_count: int
    avg_processing_latency_ms: float | None = None
    total_token_usage: int | None = None
    most_frequent_category: str | None = None


class SentimentCountItem(BaseModel):
    """Sentiment count and share."""

    sentiment: str
    count: int
    percentage: float


class SentimentBreakdownResponse(BaseModel):
    """Sentiment distribution across persisted feedback."""

    total_analyzed: int
    items: list[SentimentCountItem]


class CategoryCountItem(BaseModel):
    """Category count item."""

    category: str
    count: int


class CategoryBreakdownResponse(BaseModel):
    """Category counts ordered by frequency."""

    total_analyzed: int
    items: list[CategoryCountItem]


class PriorityBreakdownResponse(BaseModel):
    """Priority counts across low, medium, high, and critical."""

    total_analyzed: int
    low: int
    medium: int
    high: int
    critical: int


class DepartmentCountItem(BaseModel):
    """Department feedback count."""

    department: str
    count: int


class DepartmentBreakdownResponse(BaseModel):
    """Department-wise feedback counts."""

    total_analyzed: int
    items: list[DepartmentCountItem]


class TrendBucketItem(BaseModel):
    """Single UTC time-series bucket with zero-filled counts."""

    bucket_start: datetime
    total: int
    positive: int
    negative: int
    neutral: int
    mixed: int


class TrendsResponse(BaseModel):
    """Time-series sentiment trend response."""

    interval: Literal["hour", "day"]
    buckets: list[TrendBucketItem]


class ModelCountItem(BaseModel):
    """Persisted event count per LLM model."""

    model_name: str
    count: int


class AIPerformanceResponse(BaseModel):
    """Database-derived AI performance metrics over persisted events.

    Note: Reflects stored analyzed events only; excludes failed or unpersisted
    duplicate inference attempts.
    """

    note: str = (
        "Metrics describe persisted analyzed events only and exclude failed or "
        "unpersisted inference attempts."
    )
    stored_event_count: int
    avg_latency_ms: float | None = None
    min_latency_ms: float | None = None
    max_latency_ms: float | None = None
    p95_latency_ms: float | None = None
    total_input_tokens: int | None = None
    total_output_tokens: int | None = None
    total_tokens: int | None = None
    model_counts: list[ModelCountItem]


class DatabaseHealthResponse(BaseModel):
    """PostgreSQL connectivity health check response."""

    status: Literal["healthy", "unhealthy"]
    database_available: bool
    latency_ms: float
    message: str
