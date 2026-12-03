"""Version 1 AI feedback analysis, health, and metrics endpoints."""

from dataclasses import asdict
from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response, status

from backend.app.api.dependencies import get_ai_service, get_groq_service
from backend.app.core.exceptions import AppError
from backend.app.schemas.ai import (
    AIAnalyzeBatchRequest,
    AIAnalyzeBatchResponse,
    AIBatchItemResult,
    AIHealthResponse,
    AIMetricsResponse,
)
from backend.app.schemas.feedback import FeedbackCreateRequest
from backend.app.services.ai_service import AIService
from backend.app.services.groq_service import GroqService
from streaming.schemas import AnalyzedFeedbackEvent

router = APIRouter(prefix="/ai", tags=["AI"])


@router.post(
    "/analyze",
    response_model=AnalyzedFeedbackEvent,
    status_code=status.HTTP_200_OK,
    summary="Analyze a single customer feedback message using Groq LLM",
)
async def analyze_feedback(
    payload: FeedbackCreateRequest,
    request: Request,
    ai_service: Annotated[AIService, Depends(get_ai_service)],
) -> AnalyzedFeedbackEvent:
    """Analyze feedback with Groq LLM and return validated intelligence + metadata."""
    request_id = getattr(request.state, "request_id", "unknown")
    return await ai_service.analyze_request(payload, request_id=request_id)


@router.post(
    "/analyze/batch",
    response_model=AIAnalyzeBatchResponse,
    status_code=status.HTTP_200_OK,
    summary="Analyze up to 10 feedback events concurrently (non-atomic)",
)
async def analyze_feedback_batch(
    payload: AIAnalyzeBatchRequest,
    request: Request,
    response: Response,
    ai_service: Annotated[AIService, Depends(get_ai_service)],
) -> AIAnalyzeBatchResponse:
    """Analyze a bounded batch of feedback events with partial-failure support.

    HTTP status behavior:
    - 200 OK: all events analyzed successfully.
    - 207 Multi-Status: partial success (some succeeded, some failed).
    - 503 Service Unavailable: zero events succeeded.
    """
    request_id = getattr(request.state, "request_id", "unknown")
    outcomes = await ai_service.analyze_batch(payload.events, request_id=request_id)

    results: list[AIBatchItemResult] = []
    succeeded = 0
    failed = 0

    for idx, outcome in enumerate(outcomes):
        if isinstance(outcome, Exception):
            failed += 1
            err_code = outcome.code if isinstance(outcome, AppError) else "AI_ERROR"
            err_msg = (
                outcome.message
                if isinstance(outcome, AppError)
                else "Failed to analyze feedback event."
            )
            results.append(
                AIBatchItemResult(
                    index=idx,
                    status="failed",
                    error_code=err_code,
                    error_message=err_msg,
                )
            )
        else:
            succeeded += 1
            results.append(
                AIBatchItemResult(
                    index=idx,
                    status="success",
                    result=outcome,
                )
            )

    if failed == 0:
        response.status_code = status.HTTP_200_OK
    elif succeeded > 0:
        response.status_code = status.HTTP_207_MULTI_STATUS
    else:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return AIAnalyzeBatchResponse(
        total=len(payload.events),
        succeeded_count=succeeded,
        failed_count=failed,
        atomic=False,
        results=results,
    )


@router.get(
    "/health",
    response_model=AIHealthResponse,
    summary="Check Groq API configuration and Models API connectivity",
)
async def ai_health(
    groq_service: Annotated[GroqService, Depends(get_groq_service)],
) -> AIHealthResponse:
    """Verify Groq API reachability and model listing without paid inference."""
    health = await groq_service.check_health()
    is_healthy = health.groq_available or (
        health.ai_provider == "mock" and health.configured
    )
    return AIHealthResponse(
        status="healthy" if is_healthy else "unhealthy",
        **asdict(health),
    )


@router.get(
    "/metrics",
    response_model=AIMetricsResponse,
    summary="Retrieve process-local FastAPI AI inference metrics",
)
async def ai_metrics(
    groq_service: Annotated[GroqService, Depends(get_groq_service)],
) -> AIMetricsResponse:
    """Return process-local AI request, token, retry, and latency counters."""
    return AIMetricsResponse(**asdict(groq_service.get_metrics()))
