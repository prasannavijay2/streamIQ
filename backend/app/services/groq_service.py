"""Asynchronous Groq LLM client service with retries, circuit breaker, semaphore, and metrics."""

import asyncio
from dataclasses import dataclass
import logging
import threading
import time
from typing import Any, Callable

import groq
from groq import AsyncGroq
from pydantic import ValidationError

from backend.app.core.config import settings
from backend.app.core.exceptions import (
    AIAuthenticationError,
    AIConfigurationError,
    AIInvalidOutputError,
    AIProviderError,
    AIRateLimitError,
    AITimeoutError,
    CircuitBreakerOpenError,
)
from backend.app.core.metrics import (
    AI_INFERENCE_DURATION_SECONDS,
    AI_PROCESSING_TOTAL,
    AI_RATE_LIMITS_TOTAL,
    AI_RETRIES_TOTAL,
    AI_TOKENS_TOTAL,
    CIRCUIT_BREAKER_STATE,
    CIRCUIT_BREAKER_TRANSITIONS_TOTAL,
)
from backend.app.core.reliability import (
    CIRCUIT_STATE_GAUGE_VALUES,
    AsyncCircuitBreaker,
    CircuitBreakerSnapshot,
    CircuitState,
    FailureClassification,
    classify_failure,
    retry_async,
)
from backend.app.services.mock_ai import MOCK_MODEL_NAME, build_mock_analysis
from streaming.schemas import AIAnalysis

logger = logging.getLogger(__name__)

PLACEHOLDER_KEYS = {"", "your_groq_api_key_here"}


@dataclass(frozen=True)
class GroqInferenceResult:
    """Validated structured output and inference metadata from Groq."""

    analysis: AIAnalysis
    model_name: str
    latency_ms: float
    input_tokens: int | None
    output_tokens: int | None
    total_tokens: int | None


@dataclass(frozen=True)
class GroqHealthResult:
    """Result of a bounded AI provider connectivity check."""

    configured: bool
    groq_available: bool
    model_accessible: bool
    configured_model: str
    available_models_count: int
    message: str
    ai_provider: str = "groq"


@dataclass(frozen=True)
class GroqMetricsSnapshot:
    """Process-local concurrency-safe Groq/Mock AI service metrics."""

    configured: bool
    configured_model: str
    total_requests: int
    successful_analyses: int
    failed_analyses: int
    retry_count: int
    rate_limit_errors: int
    in_flight_requests: int
    avg_latency_ms: float | None
    total_input_tokens: int
    total_output_tokens: int
    ai_provider: str = "groq"


def _strict_ai_analysis_schema() -> dict[str, Any]:
    """Build a strict JSON Schema for AIAnalysis compatible with Groq json_schema mode."""
    schema = AIAnalysis.model_json_schema()
    schema["additionalProperties"] = False
    return schema


def _parse_retry_after(exc: Exception) -> float | None:
    """Extract numeric Retry-After header from an HTTP status error if present."""
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None)
    if not headers:
        return None
    raw = headers.get("retry-after") or headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return max(0.0, float(raw))
    except (TypeError, ValueError):
        return None


class GroqService:
    """Manages a reusable AsyncGroq client, concurrency limits, retries, and metrics.

    Note: `GROQ_MAX_RETRIES` represents the number of retries *after* the initial
    request (total attempts = 1 + GROQ_MAX_RETRIES). SDK-level retries are disabled
    (`max_retries=0`) to avoid nested retry multiplication.
    """

    def __init__(
        self,
        client: AsyncGroq | None = None,
        api_key: str | None = None,
        model: str | None = None,
        temperature: float | None = None,
        max_tokens: int | None = None,
        timeout_seconds: float | None = None,
        max_retries: int | None = None,
        max_concurrent_requests: int | None = None,
        response_mode: str | None = None,
        base_delay_seconds: float | None = None,
        max_delay_seconds: float | None = None,
        max_elapsed_seconds: float | None = None,
        circuit_breaker: AsyncCircuitBreaker | None = None,
        service_name: str = "fastapi",
        ai_provider: str | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        self._injected_client = client
        self._client: AsyncGroq | None = client
        self._api_key = settings.GROQ_API_KEY if api_key is None else api_key
        self._model = model or settings.GROQ_MODEL
        self._temperature = settings.GROQ_TEMPERATURE if temperature is None else temperature
        self._max_tokens = settings.GROQ_MAX_TOKENS if max_tokens is None else max_tokens
        self._timeout_seconds = (
            settings.GROQ_TIMEOUT_SECONDS if timeout_seconds is None else timeout_seconds
        )
        self._max_retries = settings.GROQ_MAX_RETRIES if max_retries is None else max_retries
        self._max_concurrent = (
            settings.GROQ_MAX_CONCURRENT_REQUESTS
            if max_concurrent_requests is None
            else max_concurrent_requests
        )
        self._response_mode = (response_mode or settings.GROQ_RESPONSE_MODE).strip().lower()
        self._base_delay_seconds = (
            settings.RETRY_BASE_DELAY_SECONDS if base_delay_seconds is None else base_delay_seconds
        )
        self._max_delay_seconds = (
            settings.RETRY_MAX_DELAY_SECONDS if max_delay_seconds is None else max_delay_seconds
        )
        self._max_elapsed_seconds = (
            settings.RETRY_MAX_ELAPSED_SECONDS
            if max_elapsed_seconds is None
            else max_elapsed_seconds
        )
        self._service_name = service_name
        self._ai_provider = (ai_provider or settings.AI_PROVIDER or "groq").strip().lower()
        if self._ai_provider not in ("groq", "mock"):
            raise AIConfigurationError(f"Unsupported AI_PROVIDER: {self._ai_provider}")
        if self._ai_provider == "mock" and model is None:
            self._model = MOCK_MODEL_NAME
        self._clock = clock
        self._sleep = sleep

        def _on_cb_transition(
            old_state: CircuitState,
            new_state: CircuitState,
            reason: str,
        ) -> None:
            CIRCUIT_BREAKER_STATE.labels(
                service=self._service_name,
                breaker="groq_inference",
            ).set(CIRCUIT_STATE_GAUGE_VALUES[new_state])
            CIRCUIT_BREAKER_TRANSITIONS_TOTAL.labels(
                service=self._service_name,
                breaker="groq_inference",
                to_state=new_state.value,
            ).inc()

        self._circuit_breaker = circuit_breaker or AsyncCircuitBreaker(
            name="groq_inference",
            failure_threshold=settings.CIRCUIT_BREAKER_FAILURE_THRESHOLD,
            recovery_timeout_seconds=settings.CIRCUIT_BREAKER_RECOVERY_TIMEOUT_SECONDS,
            half_open_max_calls=settings.CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS,
            clock=clock,
            on_state_change=_on_cb_transition,
        )
        CIRCUIT_BREAKER_STATE.labels(
            service=self._service_name,
            breaker=self._circuit_breaker.name,
        ).set(CIRCUIT_STATE_GAUGE_VALUES[self._circuit_breaker.snapshot().state])

        self._semaphore = asyncio.Semaphore(max(1, self._max_concurrent))
        self._configured = False

        self._metrics_lock = threading.Lock()
        self._total_requests = 0
        self._successful_analyses = 0
        self._failed_analyses = 0
        self._retry_count = 0
        self._rate_limit_errors = 0
        self._in_flight_requests = 0
        self._total_latency_ms = 0.0
        self._total_input_tokens = 0
        self._total_output_tokens = 0

    def startup(self) -> None:
        """Initialize the reusable AsyncGroq client (or deterministic mock mode)."""
        if self._ai_provider == "mock":
            self._client = None
            self._configured = True
            logger.info(
                "GroqService started in deterministic MOCK AI mode (model=%s; no external LLM calls).",
                self._model,
            )
            return

        if self._injected_client is not None:
            self._client = self._injected_client
            self._configured = True
            logger.info("GroqService initialized with injected AsyncGroq client.")
            return

        cleaned_key = (self._api_key or "").strip()
        if cleaned_key in PLACEHOLDER_KEYS:
            self._client = None
            self._configured = False
            logger.warning(
                "GroqService started unconfigured: GROQ_API_KEY is missing or placeholder."
            )
            return

        # Disable SDK retries (max_retries=0) so application-level bounded retries control attempts.
        self._client = AsyncGroq(
            api_key=cleaned_key,
            max_retries=0,
            timeout=self._timeout_seconds,
        )
        self._configured = True
        logger.info(
            "GroqService initialized (model=%s response_mode=%s max_concurrent=%d).",
            self._model,
            self._response_mode,
            self._max_concurrent,
        )

    async def shutdown(self) -> None:
        """Close the reusable AsyncGroq client cleanly."""
        if self._client is not None:
            close_fn = getattr(self._client, "close", None)
            if close_fn is not None:
                await close_fn()
        self._configured = False
        logger.info("GroqService shut down.")

    def _require_client(self) -> AsyncGroq:
        if not self._configured or self._client is None:
            raise AIConfigurationError()
        return self._client

    def _build_response_format(self) -> dict[str, Any]:
        if self._response_mode == "json_object":
            return {"type": "json_object"}
        return {
            "type": "json_schema",
            "json_schema": {
                "name": "ai_analysis",
                "strict": True,
                "schema": _strict_ai_analysis_schema(),
            },
        }

    def _parse_completion(self, response: Any) -> tuple[AIAnalysis, int | None, int | None, int | None]:
        choices = getattr(response, "choices", None)
        if not choices:
            raise AIInvalidOutputError("AI model returned no completion choices.")

        choice = choices[0]
        finish_reason = getattr(choice, "finish_reason", None)
        if finish_reason == "length":
            raise AIInvalidOutputError("AI model response was truncated due to token limit.")

        message = getattr(choice, "message", None)
        if message is None:
            raise AIInvalidOutputError("AI model response is missing message content.")

        refusal = getattr(message, "refusal", None)
        if refusal:
            raise AIInvalidOutputError("AI model refused to analyze the feedback.")

        content = getattr(message, "content", None)
        if not content or not isinstance(content, str):
            raise AIInvalidOutputError("AI model returned empty response content.")

        try:
            analysis = AIAnalysis.model_validate_json(content)
        except ValidationError as exc:
            raise AIInvalidOutputError(
                "AI model output failed structured schema validation."
            ) from exc

        usage = getattr(response, "usage", None)
        in_tok = getattr(usage, "prompt_tokens", None) if usage is not None else None
        out_tok = getattr(usage, "completion_tokens", None) if usage is not None else None
        tot_tok = getattr(usage, "total_tokens", None) if usage is not None else None
        return analysis, in_tok, out_tok, tot_tok

    @property
    def circuit_breaker(self) -> AsyncCircuitBreaker:
        """Expose the process-local Groq circuit breaker."""
        return self._circuit_breaker

    def get_circuit_breaker_snapshot(self) -> CircuitBreakerSnapshot:
        """Return a snapshot of the process-local circuit breaker state."""
        return self._circuit_breaker.snapshot()

    async def analyze_feedback(
        self,
        system_prompt: str,
        user_prompt: str,
        stop_event: asyncio.Event | None = None,
    ) -> GroqInferenceResult:
        """Run bounded, concurrency-limited Groq or deterministic mock inference."""
        if self._ai_provider == "mock":
            with self._metrics_lock:
                self._total_requests += 1
                self._in_flight_requests += 1
            start_time = self._clock()
            try:
                analysis = build_mock_analysis(user_prompt)
                latency_ms = max(1.0, round((self._clock() - start_time) * 1000.0, 2))
                with self._metrics_lock:
                    self._successful_analyses += 1
                    self._total_latency_ms += latency_ms
                AI_PROCESSING_TOTAL.labels(service=self._service_name, outcome="success").inc()
                AI_INFERENCE_DURATION_SECONDS.labels(
                    service=self._service_name,
                    model=self._model,
                ).observe(latency_ms / 1000.0)
                return GroqInferenceResult(
                    analysis=analysis,
                    model_name=self._model,
                    latency_ms=latency_ms,
                    input_tokens=0,
                    output_tokens=0,
                    total_tokens=0,
                )
            finally:
                with self._metrics_lock:
                    self._in_flight_requests = max(0, self._in_flight_requests - 1)

        client = self._require_client()

        with self._metrics_lock:
            self._total_requests += 1
            self._in_flight_requests += 1

        start_time = self._clock()
        overall_deadline = max(
            self._timeout_seconds * (1 + max(0, self._max_retries)),
            self._max_elapsed_seconds + self._timeout_seconds,
        )
        is_probe = False

        try:
            is_probe = await self._circuit_breaker.before_call()
        except CircuitBreakerOpenError:
            with self._metrics_lock:
                self._failed_analyses += 1
                self._in_flight_requests = max(0, self._in_flight_requests - 1)
            AI_PROCESSING_TOTAL.labels(service=self._service_name, outcome="circuit_open").inc()
            raise

        try:
            async with self._semaphore:
                result = await asyncio.wait_for(
                    self._execute_with_retries(
                        client,
                        system_prompt,
                        user_prompt,
                        stop_event=stop_event,
                    ),
                    timeout=overall_deadline,
                )

            latency_ms = max(0.0, (self._clock() - start_time) * 1000.0)
            analysis, in_tok, out_tok, tot_tok = result
            await self._circuit_breaker.record_success(is_probe=is_probe)

            with self._metrics_lock:
                self._successful_analyses += 1
                self._total_latency_ms += latency_ms
                if in_tok is not None:
                    self._total_input_tokens += in_tok
                if out_tok is not None:
                    self._total_output_tokens += out_tok

            AI_PROCESSING_TOTAL.labels(service=self._service_name, outcome="success").inc()
            AI_INFERENCE_DURATION_SECONDS.labels(
                service=self._service_name,
                model=self._model,
            ).observe(latency_ms / 1000.0)
            if in_tok is not None:
                AI_TOKENS_TOTAL.labels(service=self._service_name, token_type="input").inc(in_tok)
            if out_tok is not None:
                AI_TOKENS_TOTAL.labels(service=self._service_name, token_type="output").inc(out_tok)
            if tot_tok is not None:
                AI_TOKENS_TOTAL.labels(service=self._service_name, token_type="total").inc(tot_tok)

            return GroqInferenceResult(
                analysis=analysis,
                model_name=self._model,
                latency_ms=round(latency_ms, 2),
                input_tokens=in_tok,
                output_tokens=out_tok,
                total_tokens=tot_tok,
            )
        except asyncio.CancelledError:
            await self._circuit_breaker.record_failure(qualifies=False, is_probe=is_probe)
            with self._metrics_lock:
                self._failed_analyses += 1
            raise
        except asyncio.TimeoutError as exc:
            await self._circuit_breaker.record_failure(qualifies=True, is_probe=is_probe)
            with self._metrics_lock:
                self._failed_analyses += 1
            AI_PROCESSING_TOTAL.labels(service=self._service_name, outcome="transient_error").inc()
            raise AITimeoutError("AI inference exceeded overall operation deadline.") from exc
        except Exception as exc:
            classification = classify_failure(exc)
            await self._circuit_breaker.record_failure(
                qualifies=classification.trip_circuit_breaker,
                is_probe=is_probe,
            )
            with self._metrics_lock:
                self._failed_analyses += 1
            AI_PROCESSING_TOTAL.labels(
                service=self._service_name,
                outcome=classification.category.value,
            ).inc()
            raise
        finally:
            with self._metrics_lock:
                self._in_flight_requests = max(0, self._in_flight_requests - 1)

    async def _execute_with_retries(
        self,
        client: AsyncGroq,
        system_prompt: str,
        user_prompt: str,
        stop_event: asyncio.Event | None = None,
    ) -> tuple[AIAnalysis, int | None, int | None, int | None]:
        """Execute chat completion with centralized bounded retries and cancellation."""
        response_format = self._build_response_format()

        async def _single_attempt() -> tuple[AIAnalysis, int | None, int | None, int | None]:
            try:
                response = await asyncio.wait_for(
                    client.chat.completions.create(
                        model=self._model,
                        messages=[
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": user_prompt},
                        ],
                        temperature=self._temperature,
                        max_tokens=self._max_tokens,
                        response_format=response_format,
                    ),
                    timeout=self._timeout_seconds,
                )
                return self._parse_completion(response)
            except groq.AuthenticationError as exc:
                raise AIAuthenticationError() from exc
            except (groq.BadRequestError, groq.NotFoundError) as exc:
                raise AIConfigurationError(
                    f"AI model or request parameters rejected by provider: {self._model}"
                ) from exc
            except AIInvalidOutputError:
                raise
            except groq.RateLimitError as exc:
                with self._metrics_lock:
                    self._rate_limit_errors += 1
                AI_RATE_LIMITS_TOTAL.labels(service=self._service_name).inc()
                retry_after = _parse_retry_after(exc)
                raise AIRateLimitError(
                    retry_after=int(retry_after) if retry_after is not None else None
                ) from exc
            except (groq.APITimeoutError, asyncio.TimeoutError) as exc:
                raise AITimeoutError() from exc
            except (groq.APIConnectionError, groq.InternalServerError) as exc:
                raise AIProviderError() from exc
            except groq.APIError as exc:
                raise AIProviderError() from exc

        def _on_retry(
            attempt: int,
            delay: float,
            classification: FailureClassification,
        ) -> None:
            with self._metrics_lock:
                self._retry_count += 1
            AI_RETRIES_TOTAL.labels(
                service=self._service_name,
                category=classification.category.value,
            ).inc()
            logger.warning(
                "Retrying Groq inference attempt=%d/%d delay_s=%.2f category=%s error_code=%s",
                attempt,
                self._max_retries,
                delay,
                classification.category.value,
                classification.error_code,
            )

        return await retry_async(
            _single_attempt,
            max_retries=self._max_retries,
            base_delay_seconds=self._base_delay_seconds,
            max_delay_seconds=self._max_delay_seconds,
            max_elapsed_seconds=self._max_elapsed_seconds,
            stop_event=stop_event,
            clock=self._clock,
            sleep=self._sleep,
            on_retry=_on_retry,
        )

    async def check_health(self) -> GroqHealthResult:
        """Verify AI provider configuration and connectivity."""
        if self._ai_provider == "mock":
            return GroqHealthResult(
                ai_provider="mock",
                configured=True,
                groq_available=False,
                model_accessible=True,
                configured_model=self._model,
                available_models_count=1,
                message="Deterministic mock AI provider active (external Groq API calls disabled).",
            )
        client = self._require_client()
        try:
            models_page = await asyncio.wait_for(
                client.models.list(),
                timeout=self._timeout_seconds,
            )
        except groq.AuthenticationError as exc:
            raise AIAuthenticationError() from exc
        except (groq.APITimeoutError, asyncio.TimeoutError) as exc:
            raise AITimeoutError("Groq Models API health check timed out.") from exc
        except Exception as exc:
            raise AIProviderError("Unable to reach Groq Models API.") from exc

        model_ids = [getattr(m, "id", "") for m in getattr(models_page, "data", [])]
        model_accessible = self._model in model_ids
        return GroqHealthResult(
            configured=True,
            groq_available=True,
            model_accessible=model_accessible,
            configured_model=self._model,
            available_models_count=len(model_ids),
            message=(
                "Groq API reachable and configured model is listed. "
                "Note: model discovery does not guarantee inference success."
            ),
        )

    def get_metrics(self) -> GroqMetricsSnapshot:
        """Return concurrency-safe process-local AI metrics."""
        with self._metrics_lock:
            avg_latency = (
                round(self._total_latency_ms / self._successful_analyses, 2)
                if self._successful_analyses > 0
                else None
            )
            return GroqMetricsSnapshot(
                configured=self._configured,
                configured_model=self._model,
                total_requests=self._total_requests,
                successful_analyses=self._successful_analyses,
                failed_analyses=self._failed_analyses,
                retry_count=self._retry_count,
                rate_limit_errors=self._rate_limit_errors,
                in_flight_requests=self._in_flight_requests,
                avg_latency_ms=avg_latency,
                total_input_tokens=self._total_input_tokens,
                total_output_tokens=self._total_output_tokens,
                ai_provider=self._ai_provider,
            )
