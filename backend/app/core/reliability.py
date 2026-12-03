"""Centralized failure classification, bounded async retries, and process-local circuit breaker.

Notes:
- Retry counts (`max_retries`) represent retries *after* the initial attempt
  (total attempts = 1 + max_retries).
- `AsyncCircuitBreaker` is process-local (not shared across separate worker
  processes) and uses monotonic time for cooldown calculations.
"""

import asyncio
from dataclasses import dataclass
from enum import Enum
import json
import logging
import random
import time
from typing import Any, Awaitable, Callable, TypeVar

import groq
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError

from backend.app.core.exceptions import (
    AIAuthenticationError,
    AIConfigurationError,
    AIInvalidOutputError,
    AIProviderError,
    AIRateLimitError,
    AITimeoutError,
    CircuitBreakerOpenError,
    DatabaseUnavailableError,
    InvalidInputError,
    KafkaDeliveryError,
    KafkaDeliveryTimeoutError,
    KafkaQueueFullError,
    KafkaUnavailableError,
)
from backend.app.core.logging import sanitize_log_text

logger = logging.getLogger(__name__)
T = TypeVar("T")


class FailureCategory(str, Enum):
    """Normalized failure categories used across StreamIQ services."""

    TRANSIENT_INFRA = "transient_infra"
    RATE_LIMIT = "rate_limit"
    PERMANENT_VALIDATION = "permanent_validation"
    AI_RESPONSE_VALIDATION = "ai_response_validation"
    AUTH_OR_CONFIG = "auth_or_config"
    UNEXPECTED = "unexpected"


@dataclass(frozen=True)
class FailureClassification:
    """Actionable failure classification metadata."""

    category: FailureCategory
    retryable: bool
    dlq_eligible: bool
    trip_circuit_breaker: bool
    stop_worker: bool
    error_code: str
    exception_type: str
    sanitized_message: str
    retry_after_seconds: float | None = None


def extract_retry_after_seconds(exc: Exception) -> float | None:
    """Extract numeric Retry-After from an HTTP response or AppError attribute."""
    direct = getattr(exc, "retry_after", None)
    if direct is not None:
        try:
            return max(0.0, float(direct))
        except (TypeError, ValueError):
            pass
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None) or getattr(exc, "headers", None)
    if not headers:
        return None
    raw = headers.get("retry-after") or headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return max(0.0, float(raw))
    except (TypeError, ValueError):
        return None


def classify_failure(exc: Exception) -> FailureClassification:
    """Classify an exception into retry, DLQ, circuit breaker, and worker actions."""
    exc_type = type(exc).__name__
    msg = sanitize_log_text(str(exc) or exc_type, max_length=400)
    retry_after = extract_retry_after_seconds(exc)

    if isinstance(
        exc,
        (
            AIAuthenticationError,
            AIConfigurationError,
            groq.AuthenticationError,
            groq.PermissionDeniedError,
        ),
    ):
        return FailureClassification(
            category=FailureCategory.AUTH_OR_CONFIG,
            retryable=False,
            dlq_eligible=False,
            trip_circuit_breaker=False,
            stop_worker=True,
            error_code=getattr(exc, "code", "AI_AUTH_OR_CONFIG_ERROR"),
            exception_type=exc_type,
            sanitized_message=msg,
        )

    if isinstance(exc, (AIRateLimitError, groq.RateLimitError)):
        return FailureClassification(
            category=FailureCategory.RATE_LIMIT,
            retryable=True,
            dlq_eligible=False,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code=getattr(exc, "code", "AI_RATE_LIMITED"),
            exception_type=exc_type,
            sanitized_message=msg,
            retry_after_seconds=retry_after,
        )

    if isinstance(exc, CircuitBreakerOpenError):
        return FailureClassification(
            category=FailureCategory.TRANSIENT_INFRA,
            retryable=False,
            dlq_eligible=False,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code="CIRCUIT_BREAKER_OPEN",
            exception_type=exc_type,
            sanitized_message=msg,
            retry_after_seconds=retry_after,
        )

    if isinstance(exc, AIInvalidOutputError):
        return FailureClassification(
            category=FailureCategory.AI_RESPONSE_VALIDATION,
            retryable=False,
            dlq_eligible=True,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code="AI_INVALID_OUTPUT",
            exception_type=exc_type,
            sanitized_message=msg,
        )

    if isinstance(
        exc,
        (
            InvalidInputError,
            ValidationError,
            json.JSONDecodeError,
            UnicodeDecodeError,
            ValueError,
        ),
    ):
        return FailureClassification(
            category=FailureCategory.PERMANENT_VALIDATION,
            retryable=False,
            dlq_eligible=True,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code=getattr(exc, "code", "INVALID_EVENT"),
            exception_type=exc_type,
            sanitized_message=msg,
        )

    if isinstance(
        exc,
        (
            AITimeoutError,
            AIProviderError,
            groq.APITimeoutError,
            groq.APIConnectionError,
            groq.InternalServerError,
            asyncio.TimeoutError,
        ),
    ):
        return FailureClassification(
            category=FailureCategory.TRANSIENT_INFRA,
            retryable=True,
            dlq_eligible=False,
            trip_circuit_breaker=True,
            stop_worker=False,
            error_code=getattr(exc, "code", "AI_TRANSIENT_ERROR"),
            exception_type=exc_type,
            sanitized_message=msg,
            retry_after_seconds=retry_after,
        )

    if isinstance(exc, groq.APIStatusError):
        status_code = getattr(exc, "status_code", None) or 500
        if status_code >= 500 or status_code == 408:
            return FailureClassification(
                category=FailureCategory.TRANSIENT_INFRA,
                retryable=True,
                dlq_eligible=False,
                trip_circuit_breaker=True,
                stop_worker=False,
                error_code="AI_PROVIDER_ERROR",
                exception_type=exc_type,
                sanitized_message=msg,
                retry_after_seconds=retry_after,
            )
        return FailureClassification(
            category=FailureCategory.PERMANENT_VALIDATION,
            retryable=False,
            dlq_eligible=True,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code="AI_CLIENT_ERROR",
            exception_type=exc_type,
            sanitized_message=msg,
        )

    if isinstance(
        exc,
        (
            KafkaUnavailableError,
            KafkaQueueFullError,
            KafkaDeliveryError,
            KafkaDeliveryTimeoutError,
            DatabaseUnavailableError,
            OperationalError,
        ),
    ):
        return FailureClassification(
            category=FailureCategory.TRANSIENT_INFRA,
            retryable=True,
            dlq_eligible=False,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code=getattr(exc, "code", "INFRASTRUCTURE_TRANSIENT_ERROR"),
            exception_type=exc_type,
            sanitized_message=msg,
        )

    if isinstance(exc, IntegrityError):
        return FailureClassification(
            category=FailureCategory.PERMANENT_VALIDATION,
            retryable=False,
            dlq_eligible=True,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code="DATABASE_INTEGRITY_ERROR",
            exception_type=exc_type,
            sanitized_message=msg,
        )

    if isinstance(exc, SQLAlchemyError):
        return FailureClassification(
            category=FailureCategory.TRANSIENT_INFRA,
            retryable=True,
            dlq_eligible=False,
            trip_circuit_breaker=False,
            stop_worker=False,
            error_code="DATABASE_UNAVAILABLE",
            exception_type=exc_type,
            sanitized_message=msg,
        )

    return FailureClassification(
        category=FailureCategory.UNEXPECTED,
        retryable=False,
        dlq_eligible=False,
        trip_circuit_breaker=False,
        stop_worker=False,
        error_code="INTERNAL_ERROR",
        exception_type=exc_type,
        sanitized_message=msg,
    )


def compute_backoff_delay(
    attempt: int,
    *,
    base_delay_seconds: float,
    max_delay_seconds: float,
    retry_after_seconds: float | None = None,
    jitter_fn: Callable[[float, float], float] = random.uniform,
) -> float:
    """Compute bounded exponential backoff with randomized full jitter and Retry-After floor."""
    exp_delay = min(max_delay_seconds, base_delay_seconds * (2 ** max(0, attempt)))
    jittered = jitter_fn(0.0, exp_delay)
    if retry_after_seconds is not None and retry_after_seconds > 0:
        return min(max_delay_seconds, max(jittered, retry_after_seconds))
    return max(0.0, jittered)


async def retry_async(
    operation: Callable[[], Awaitable[T]],
    *,
    max_retries: int,
    base_delay_seconds: float,
    max_delay_seconds: float,
    max_elapsed_seconds: float,
    classifier: Callable[[Exception], FailureClassification] = classify_failure,
    stop_event: asyncio.Event | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    jitter_fn: Callable[[float, float], float] = random.uniform,
    on_retry: Callable[[int, float, FailureClassification], None] | None = None,
) -> T:
    """Execute an async operation with bounded retries, jitter, Retry-After, and cancellation."""
    started = clock()
    retries_used = 0
    while True:
        if stop_event is not None and stop_event.is_set():
            raise asyncio.CancelledError("Retry aborted due to shutdown.")
        try:
            return await operation()
        except Exception as exc:
            classification = classifier(exc)
            elapsed = clock() - started
            if (
                not classification.retryable
                or retries_used >= max(0, max_retries)
                or elapsed >= max_elapsed_seconds
            ):
                raise

            delay = compute_backoff_delay(
                retries_used,
                base_delay_seconds=base_delay_seconds,
                max_delay_seconds=max_delay_seconds,
                retry_after_seconds=classification.retry_after_seconds,
                jitter_fn=jitter_fn,
            )
            remaining_budget = max(0.0, max_elapsed_seconds - elapsed)
            if remaining_budget <= 0.0:
                raise
            delay = min(delay, remaining_budget)
            retries_used += 1
            if on_retry is not None:
                on_retry(retries_used, delay, classification)

            if stop_event is not None:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=delay)
                    raise asyncio.CancelledError("Retry sleep cancelled due to shutdown.")
                except asyncio.TimeoutError:
                    pass
            else:
                await sleep(delay)


class CircuitState(str, Enum):
    """Circuit breaker states."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


CIRCUIT_STATE_GAUGE_VALUES: dict[CircuitState, int] = {
    CircuitState.CLOSED: 0,
    CircuitState.HALF_OPEN: 1,
    CircuitState.OPEN: 2,
}


@dataclass(frozen=True)
class CircuitBreakerSnapshot:
    """Point-in-time snapshot of process-local circuit breaker state."""

    state: CircuitState
    consecutive_failures: int
    failure_threshold: int
    recovery_timeout_seconds: float
    half_open_in_flight: int
    half_open_max_calls: int
    open_until_monotonic: float | None
    last_transition_epoch: float


class AsyncCircuitBreaker:
    """Process-local async concurrency-safe circuit breaker using monotonic time."""

    def __init__(
        self,
        *,
        name: str = "groq_inference",
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 30.0,
        half_open_max_calls: int = 1,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        on_state_change: Callable[[CircuitState, CircuitState, str], None] | None = None,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if recovery_timeout_seconds <= 0:
            raise ValueError("recovery_timeout_seconds must be > 0")
        if half_open_max_calls < 1:
            raise ValueError("half_open_max_calls must be >= 1")

        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.half_open_max_calls = half_open_max_calls
        self._clock = clock
        self._wall_clock = wall_clock
        self._on_state_change = on_state_change

        self._lock = asyncio.Lock()
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_in_flight = 0
        self._last_transition_epoch = wall_clock()

    def _transition(self, new_state: CircuitState, reason: str) -> None:
        old_state = self._state
        if old_state == new_state:
            return
        self._state = new_state
        self._last_transition_epoch = self._wall_clock()
        logger.warning(
            "Circuit breaker '%s' transition: %s -> %s (reason=%s)",
            self.name,
            old_state.value,
            new_state.value,
            reason,
        )
        if self._on_state_change is not None:
            self._on_state_change(old_state, new_state, reason)

    async def before_call(self) -> bool:
        """Check whether an inference call is permitted. Returns True if it is a half-open probe."""
        async with self._lock:
            now = self._clock()
            if self._state == CircuitState.OPEN:
                assert self._opened_at is not None
                elapsed = now - self._opened_at
                if elapsed >= self.recovery_timeout_seconds:
                    self._half_open_in_flight = 0
                    self._transition(CircuitState.HALF_OPEN, "recovery_timeout_elapsed")
                else:
                    remaining = max(0.0, self.recovery_timeout_seconds - elapsed)
                    raise CircuitBreakerOpenError(
                        f"Circuit breaker '{self.name}' is OPEN.",
                        retry_after_seconds=remaining,
                    )

            if self._state == CircuitState.HALF_OPEN:
                if self._half_open_in_flight >= self.half_open_max_calls:
                    raise CircuitBreakerOpenError(
                        f"Circuit breaker '{self.name}' HALF_OPEN probe limit reached.",
                        retry_after_seconds=self.recovery_timeout_seconds,
                    )
                self._half_open_in_flight += 1
                return True

            return False

    async def record_success(self, is_probe: bool = False) -> None:
        """Record a successful operation, closing the circuit if in HALF_OPEN."""
        async with self._lock:
            if is_probe and self._half_open_in_flight > 0:
                self._half_open_in_flight -= 1
            self._consecutive_failures = 0
            self._opened_at = None
            if self._state != CircuitState.CLOSED:
                self._transition(CircuitState.CLOSED, "probe_succeeded")

    async def record_failure(self, *, qualifies: bool, is_probe: bool = False) -> None:
        """Record a failed operation; open/reopen only on qualifying service failures."""
        async with self._lock:
            if is_probe and self._half_open_in_flight > 0:
                self._half_open_in_flight -= 1

            if not qualifies:
                return

            if self._state == CircuitState.HALF_OPEN:
                self._opened_at = self._clock()
                self._consecutive_failures = self.failure_threshold
                self._transition(CircuitState.OPEN, "half_open_probe_failed")
                return

            self._consecutive_failures += 1
            if (
                self._state == CircuitState.CLOSED
                and self._consecutive_failures >= self.failure_threshold
            ):
                self._opened_at = self._clock()
                self._transition(CircuitState.OPEN, "failure_threshold_reached")

    async def current_state(self) -> CircuitState:
        """Return current state, promoting OPEN -> HALF_OPEN if cooldown has elapsed."""
        async with self._lock:
            if self._state == CircuitState.OPEN and self._opened_at is not None:
                if (self._clock() - self._opened_at) >= self.recovery_timeout_seconds:
                    self._half_open_in_flight = 0
                    self._transition(CircuitState.HALF_OPEN, "recovery_timeout_elapsed")
            return self._state

    def snapshot(self) -> CircuitBreakerSnapshot:
        """Return non-blocking snapshot of current circuit breaker attributes."""
        open_until = (
            self._opened_at + self.recovery_timeout_seconds
            if self._state == CircuitState.OPEN and self._opened_at is not None
            else None
        )
        return CircuitBreakerSnapshot(
            state=self._state,
            consecutive_failures=self._consecutive_failures,
            failure_threshold=self.failure_threshold,
            recovery_timeout_seconds=self.recovery_timeout_seconds,
            half_open_in_flight=self._half_open_in_flight,
            half_open_max_calls=self.half_open_max_calls,
            open_until_monotonic=open_until,
            last_transition_epoch=self._last_transition_epoch,
        )
