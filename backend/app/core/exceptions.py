"""Centralized application exceptions and FastAPI error handlers."""

from datetime import datetime, timezone
import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from backend.app.schemas.error import ErrorDetail, ErrorResponse

logger = logging.getLogger(__name__)


class AppError(Exception):
    """Base application exception mapped to a structured JSON error response."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Any | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details
        self.headers = headers


class InvalidInputError(AppError):
    """Raised for invalid business input (HTTP 400)."""

    def __init__(self, message: str, details: Any | None = None) -> None:
        super().__init__(
            status_code=400,
            code="INVALID_INPUT",
            message=message,
            details=details,
        )


class KafkaUnavailableError(AppError):
    """Raised when the Kafka broker or producer is unavailable (HTTP 503)."""

    def __init__(
        self,
        message: str = "Kafka broker is currently unavailable.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=503,
            code="KAFKA_UNAVAILABLE",
            message=message,
            details=details,
            headers={"Retry-After": "5"},
        )


class KafkaQueueFullError(AppError):
    """Raised when the local Kafka producer queue is full (HTTP 503)."""

    def __init__(
        self,
        message: str = "Kafka producer queue is temporarily full. Please retry shortly.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=503,
            code="KAFKA_QUEUE_FULL",
            message=message,
            details=details,
            headers={"Retry-After": "1"},
        )


class KafkaDeliveryError(AppError):
    """Raised when Kafka explicitly rejects or fails to deliver a message (HTTP 503)."""

    def __init__(
        self,
        message: str = "Kafka failed to confirm message delivery.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=503,
            code="KAFKA_DELIVERY_FAILED",
            message=message,
            details=details,
        )


class KafkaDeliveryTimeoutError(AppError):
    """Raised when waiting for broker confirmation times out (HTTP 504).

    Note: The delivery outcome is unknown; retrying may create a duplicate
    business event until end-to-end idempotency is implemented.
    """

    def __init__(
        self,
        message: str = (
            "Timed out waiting for Kafka broker delivery confirmation. "
            "Delivery outcome is unknown; retrying may create a duplicate event."
        ),
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=504,
            code="KAFKA_DELIVERY_TIMEOUT",
            message=message,
            details=details,
        )


class AIConfigurationError(AppError):
    """Raised when Groq API configuration or model selection is invalid (HTTP 503)."""

    def __init__(
        self,
        message: str = "AI service is not configured. Please set a valid GROQ_API_KEY.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=503,
            code="AI_CONFIGURATION_ERROR",
            message=message,
            details=details,
        )


class AIAuthenticationError(AppError):
    """Raised when Groq rejects API credentials (HTTP 503)."""

    def __init__(
        self,
        message: str = "AI provider authentication failed.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=503,
            code="AI_AUTHENTICATION_ERROR",
            message=message,
            details=details,
        )


class AIRateLimitError(AppError):
    """Raised when Groq rate limits are exhausted after bounded retries (HTTP 429)."""

    def __init__(
        self,
        message: str = "AI provider rate limit exceeded. Please retry later.",
        retry_after: int | None = None,
        details: Any | None = None,
    ) -> None:
        headers = {"Retry-After": str(retry_after)} if retry_after is not None else None
        super().__init__(
            status_code=429,
            code="AI_RATE_LIMIT",
            message=message,
            details=details,
            headers=headers,
        )


class AIProviderError(AppError):
    """Raised when the AI provider returns an unexpected service error (HTTP 502)."""

    def __init__(
        self,
        message: str = "AI provider encountered an error while processing the request.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=502,
            code="AI_PROVIDER_ERROR",
            message=message,
            details=details,
        )


class AIInvalidOutputError(AppError):
    """Raised when the LLM returns malformed, refused, or truncated output (HTTP 502)."""

    def __init__(
        self,
        message: str = "AI model returned invalid or incomplete structured output.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=502,
            code="AI_INVALID_OUTPUT",
            message=message,
            details=details,
        )


class AITimeoutError(AppError):
    """Raised when an AI inference or health check exceeds its deadline (HTTP 504)."""

    def __init__(
        self,
        message: str = "AI service request timed out.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=504,
            code="AI_TIMEOUT",
            message=message,
            details=details,
        )


class NotFoundError(AppError):
    """Raised when a requested resource does not exist (HTTP 404)."""

    def __init__(
        self,
        message: str = "Requested resource was not found.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=404,
            code="NOT_FOUND",
            message=message,
            details=details,
        )


class DatabaseUnavailableError(AppError):
    """Raised when PostgreSQL is unreachable or fails a health/query check (HTTP 503)."""

    def __init__(
        self,
        message: str = "Database service is currently unavailable.",
        details: Any | None = None,
    ) -> None:
        super().__init__(
            status_code=503,
            code="DATABASE_UNAVAILABLE",
            message=message,
            details=details,
            headers={"Retry-After": "5"},
        )


class CircuitBreakerOpenError(AppError):
    """Raised when the process-local AI circuit breaker is OPEN (HTTP 503)."""

    def __init__(
        self,
        message: str = "AI service circuit breaker is open. Please retry shortly.",
        retry_after_seconds: float | None = None,
        details: Any | None = None,
    ) -> None:
        headers = (
            {"Retry-After": str(max(1, int(round(retry_after_seconds))))}
            if retry_after_seconds is not None
            else {"Retry-After": "30"}
        )
        super().__init__(
            status_code=503,
            code="CIRCUIT_BREAKER_OPEN",
            message=message,
            details=details,
            headers=headers,
        )


def _get_request_id(request: Request) -> str:
    return getattr(request.state, "request_id", "unknown")


def _build_error_response(
    status_code: int,
    code: str,
    message: str,
    request_id: str,
    details: Any | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    payload = ErrorResponse(
        success=False,
        error=ErrorDetail(code=code, message=message, details=details),
        request_id=request_id,
        timestamp=datetime.now(timezone.utc),
    )
    return JSONResponse(
        status_code=status_code,
        content=payload.model_dump(mode="json"),
        headers=headers,
    )


def register_exception_handlers(app: FastAPI) -> None:
    """Register centralized exception handlers on the FastAPI application."""

    @app.exception_handler(AppError)
    async def handle_app_error(request: Request, exc: AppError) -> JSONResponse:
        request_id = _get_request_id(request)
        logger.warning(
            "request_id=%s method=%s path=%s status=%d error_code=%s message=%s",
            request_id,
            request.method,
            request.url.path,
            exc.status_code,
            exc.code,
            exc.message,
        )
        return _build_error_response(
            status_code=exc.status_code,
            code=exc.code,
            message=exc.message,
            request_id=request_id,
            details=exc.details,
            headers=exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        request_id = _get_request_id(request)
        sanitized_errors = [
            {
                "loc": list(err.get("loc", [])),
                "msg": err.get("msg", "Invalid value"),
                "type": err.get("type", "validation_error"),
            }
            for err in exc.errors()
        ]
        logger.warning(
            "request_id=%s method=%s path=%s status=422 error_code=VALIDATION_ERROR count=%d",
            request_id,
            request.method,
            request.url.path,
            len(sanitized_errors),
        )
        return _build_error_response(
            status_code=422,
            code="VALIDATION_ERROR",
            message="Request validation failed.",
            request_id=request_id,
            details=sanitized_errors,
        )

    @app.exception_handler(SQLAlchemyError)
    async def handle_database_error(
        request: Request,
        exc: SQLAlchemyError,
    ) -> JSONResponse:
        request_id = _get_request_id(request)
        logger.error(
            "request_id=%s method=%s path=%s status=503 error_code=DATABASE_ERROR type=%s",
            request_id,
            request.method,
            request.url.path,
            type(exc).__name__,
        )
        return _build_error_response(
            status_code=503,
            code="DATABASE_UNAVAILABLE",
            message="Database operation failed. Please retry shortly.",
            request_id=request_id,
            headers={"Retry-After": "5"},
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        request_id = _get_request_id(request)
        logger.exception(
            "request_id=%s method=%s path=%s status=500 error_code=INTERNAL_SERVER_ERROR",
            request_id,
            request.method,
            request.url.path,
        )
        return _build_error_response(
            status_code=500,
            code="INTERNAL_SERVER_ERROR",
            message="An unexpected internal error occurred.",
            request_id=request_id,
        )
