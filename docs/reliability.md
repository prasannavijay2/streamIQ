# StreamIQ Reliability & Error-Handling Architecture (Phase 12)

## 1. Failure Classification
Centralized in `backend/app/core/reliability.py` (`classify_failure`):
- **Transient Infrastructure (`transient_infra`):** Network timeouts, Groq `5xx`/connection errors, Kafka timeouts/publish errors, PostgreSQL `OperationalError`. Retryable; does **not** route directly to DLQ.
- **Rate Limits (`rate_limit`):** Groq HTTP `429`. Retryable with `Retry-After` respect and sliding-window throttling; does **not** trip the circuit breaker.
- **Permanent Event Validation (`permanent_validation`):** Malformed UTF-8, invalid JSON, Pydantic `FeedbackEvent` / `AnalyzedFeedbackEvent` validation errors. Non-retryable; routed to `feedback-dlq`.
- **AI Output Validation (`ai_response_validation`):** Groq returned truncated/refused/schema-invalid JSON (`AIInvalidOutputError`). Non-retryable; routed to `feedback-dlq` without tripping the circuit breaker.
- **Authentication / Configuration (`auth_or_config`):** Invalid `GROQ_API_KEY` or unsupported model (`401`/`403`/`400`/`404`). Stops the affected worker immediately with sanitized diagnostics.
- **Unexpected (`unexpected`):** Unhandled programming errors; never silently dropped or sent to DLQ.

## 2. Retry Strategy
- **Single Retry Layer:** Groq SDK retries are disabled (`max_retries=0`) so `GroqService` + `retry_async` are the sole retry layer.
- **Semantics:** `GROQ_MAX_RETRIES` (default `3`) counts retries *after* the initial attempt (`total_attempts = 1 + GROQ_MAX_RETRIES = 4`).
- **Backoff:** Bounded exponential backoff with randomized full jitter (`RETRY_BASE_DELAY_SECONDS=1`, `RETRY_MAX_DELAY_SECONDS=30`), `Retry-After` floor, `RETRY_MAX_ELAPSED_SECONDS=120` cap, and `stop_event` cancellation support.

## 3. Process-Local Circuit Breaker
- Implemented in `AsyncCircuitBreaker` (`backend/app/core/reliability.py`) using `asyncio.Lock` and `time.monotonic()`.
- States: `CLOSED` -> `OPEN` (after `CIRCUIT_BREAKER_FAILURE_THRESHOLD=5` qualifying infra failures, counting 1 logical operation rather than every retry) -> `HALF_OPEN` (after `CIRCUIT_BREAKER_RECOVERY_TIMEOUT_SECONDS=30`, allowing `CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS=1` probe) -> `CLOSED` on probe success or `OPEN` on probe failure.
- **Process-local limitation:** State is local to each Python process (FastAPI vs `ai_processor`) and not shared via Redis.
- **Kafka Integration:** When `CircuitBreakerOpenError` occurs in `AIStreamProcessor`, the worker seeks back to the uncommitted offset, pauses the partition, keeps polling Kafka (`poll(0.1)`) to maintain consumer group membership, and resumes once the breaker leaves `OPEN`.

## 4. Kafka Offset Management & Failure Windows
- **At-least-once semantics** (never claims end-to-end exactly-once):
  - `enable.auto.commit=False` and `enable.auto.offset.store=False` on `ai_processor`, `storage_consumer`, and `live_consumer`.
  - **AI worker:** Publishes to `analyzed-feedback` (broker-confirmed) before committing `raw-feedback` offset. If the worker crashes *between* output publication and source offset commit, reprocessing the raw event will trigger a **duplicate Groq LLM call** (database idempotency does not prevent duplicate LLM calls).
  - **Storage consumer:** Commits PostgreSQL transaction before committing `analyzed-feedback` offset. `ON CONFLICT (event_id) DO NOTHING` (first-write-wins) prevents duplicate rows and logs conflicting original payloads.

## 5. Dead Letter Queue (DLQ) & Selective Replay
- `DeadLetterEvent` (schema `1.1`) includes `failure_id`, `event_id`, `original_topic`, `original_partition`, `original_offset`, `consumer_group`, `failure_stage`, `error_type`, `error_code`, `error_message` (sanitized), `retry_count`, `retryable`, `failure_timestamp`, and bounded `original_payload` (max 2,000 chars).
- Infinite DLQ loops are blocked (`original_topic == dlq_topic` raises `ValueError`).
- **CLI Commands:**
  - Read-only inspection: `.\.venv\Scripts\python.exe -m streaming.dlq_handler inspect --limit 20`
  - Selective dry-run replay: `.\.venv\Scripts\python.exe -m streaming.dlq_handler replay --event-id <id>` (pass `--execute` only after review; preserves `event_id` and may cause duplicate LLM inference).

## 6. Graceful Shutdown
- Stops accepting new dispatches, pauses/stops polling, drains or cancels in-flight tasks within `AI_SHUTDOWN_TIMEOUT_SECONDS`, flushes Kafka producers, closes consumers, closes Groq/PostgreSQL pools, and stops worker Prometheus HTTP servers.

## 7. Failure Simulation & Controlled Load Testing
- Run unit + failure simulation tests (mocked Groq/DB/Kafka):
  ```powershell
  .\.venv\Scripts\python.exe -m pytest backend\tests\test_phase12_reliability.py -v
  ```
- Run controlled synthetic load test (mocked AI inference by default):
  ```powershell
  .\.venv\Scripts\python.exe -m scripts.load_test --events 50 --rate 25 --concurrency 5
  ```
