"""Pydantic request and response schemas for AI v1 endpoints."""

from typing import Literal

from pydantic import BaseModel, Field

from backend.app.schemas.feedback import FeedbackCreateRequest
from streaming.schemas import AnalyzedFeedbackEvent


class AIAnalyzeBatchRequest(BaseModel):
    """Request payload for batch AI feedback analysis (max 10 events)."""

    events: list[FeedbackCreateRequest] = Field(..., min_length=1, max_length=10)


class AIBatchItemResult(BaseModel):
    """Per-event outcome for a non-atomic AI batch analysis request."""

    index: int
    status: Literal["success", "failed"]
    result: AnalyzedFeedbackEvent | None = None
    error_code: str | None = None
    error_message: str | None = None


class AIAnalyzeBatchResponse(BaseModel):
    """Aggregate and per-event results for batch AI feedback analysis."""

    total: int
    succeeded_count: int
    failed_count: int
    atomic: bool = False
    results: list[AIBatchItemResult]


class AIHealthResponse(BaseModel):
    """AI provider configuration and connectivity status."""

    status: Literal["healthy", "unhealthy"]
    ai_provider: Literal["groq", "mock"] = "groq"
    configured: bool
    groq_available: bool
    model_accessible: bool
    configured_model: str
    available_models_count: int
    message: str


class AIMetricsResponse(BaseModel):
    """Process-local FastAPI AI inference metrics."""

    scope: str = "process_local_fastapi_ai"
    ai_provider: Literal["groq", "mock"] = "groq"
    note: str = (
        "Metrics reset on process restart and reflect only this FastAPI process."
    )
    configured: bool
    configured_model: str
    total_requests: int
    successful_analyses: int
    failed_analyses: int
    retry_count: int
    rate_limit_errors: int
    in_flight_requests: int
    avg_latency_ms: float | None = None
    total_input_tokens: int
    total_output_tokens: int
