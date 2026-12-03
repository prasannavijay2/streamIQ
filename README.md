# StreamIQ — Real-Time AI Feedback Intelligence System

StreamIQ is an event-driven, full-stack AI streaming platform that ingests customer feedback, streams events through Apache Kafka (KRaft mode), enriches them with Groq LLM (or a deterministic mock AI provider for offline testing), persists structured intelligence in PostgreSQL, broadcasts real-time updates to a React dashboard over WebSockets, and monitors system health with Prometheus and Grafana.

## Business Problem & Solution Overview

- **Business Problem:** Product, support, and security teams receive high-volume feedback across multiple channels (`website`, `mobile_app`, `email`, `support_chat`), making it slow to detect critical incidents (such as security alerts or duplicate payment charges) and hard to track sentiment trends in real time.
- **Solution:** StreamIQ decouples ingestion from AI inference and storage using Apache Kafka, classifies each event with structured LLM intelligence (`sentiment`, `category`, `priority`, `department`, `requires_escalation`), persists records idempotently in PostgreSQL, and streams live alerts to operators via WebSockets.

## Key Features

- **Event-Driven Kafka Streaming (KRaft):** Partitioned `raw-feedback`, `analyzed-feedback`, and `feedback-dlq` topics with manual offset commits (at-least-once semantics).
- **Structured AI Enrichment (`groq` or `mock`):** Validated `AIAnalysis` JSON outputs via Groq (`openai/gpt-oss-20b`) or deterministic `AI_PROVIDER=mock` mode.
- **Reliability Patterns:** Centralized failure classification, bounded exponential backoff + jitter, process-local async circuit breaker with Kafka partition pause/resume, and standardized DLQ with dry-run-by-default selective replay.
- **Idempotent Persistence & Analytics:** PostgreSQL 17 + SQLAlchemy + Alembic migrations with `ON CONFLICT (event_id) DO NOTHING` (first-write-wins) and REST analytics APIs.
- **Real-Time Live Dashboard:** React 18 + Tailwind + Recharts + TanStack Query + WebSockets with critical alert notifications, pause/resume, and Prometheus-backed monitoring views.
- **Observability & Containerization:** Prometheus scraping FastAPI (`8000`), AI worker (`9101`), and storage worker (`9102`), Grafana provisioning + alert rules, and full Docker Compose deployment behind Nginx.

## Architecture Diagram

```mermaid
flowchart LR
    UI["React Dashboard (Browser)"] -->|"HTTP / WS :5173"| Nginx["Nginx Reverse Proxy"]
    Gen["Synthetic Data Generator"] -->|"raw-feedback"| KafkaRaw["Kafka: raw-feedback (3p)"]
    Nginx -->|"/api/* & /ws/*"| API["FastAPI Backend (:8000)"]
    API -->|"publish_event"| KafkaRaw
    KafkaRaw -->|"ai-processing-group"| AIWorker["AI Stream Processor (:9101)"]
    AIWorker -->|"Groq API or Mock AI"| LLM["Groq LLM / Mock Provider"]
    AIWorker -->|"invalid / unrecoverable"| DLQ["Kafka: feedback-dlq (1p)"]
    AIWorker -->|"analyzed-feedback"| KafkaAnalyzed["Kafka: analyzed-feedback (3p)"]
    KafkaAnalyzed -->|"streamiq-storage-group"| Storage["Storage Consumer (:9102)"]
    Storage -->|"idempotent insert"| PG[("PostgreSQL 17")]
    KafkaAnalyzed -->|"streamiq-dashboard-group"| LiveWS["FastAPI WebSocket Consumer"]
    LiveWS -->|"WS push"| Nginx
    API -->|"analytics & history"| PG
    Prom["Prometheus (:9090)"] -->|"scrape /metrics"| API
    Prom -->|"scrape :9101"| AIWorker
    Prom -->|"scrape :9102"| Storage
    Grafana["Grafana (:3000)"] -->|"PromQL"| Prom
```

## Technology Stack

- **Frontend:** React 18, Vite, Tailwind CSS, TanStack Query, Recharts, Lucide React, Nginx
- **Backend:** Python 3.12, FastAPI, Pydantic v2, pydantic-settings, Uvicorn
- **Streaming:** Apache Kafka 4.0 (KRaft mode), `confluent-kafka`
- **AI Enrichment:** Groq LLM API (`groq` SDK) + deterministic Mock AI provider
- **Database & ORM:** PostgreSQL 17, SQLAlchemy 2.x (async), `psycopg` 3, Alembic
- **Observability:** Prometheus (`prom/prometheus:v2.55.1`), Grafana (`grafana/grafana:11.3.1`), `prometheus-client`
- **Testing & CI:** pytest, httpx, Vitest, React Testing Library, Playwright, GitHub Actions, Docker Compose

## Project Structure

```text
StreamIQ/
├── backend/
│   ├── app/
│   │   ├── api/            # FastAPI route handlers
│   │   ├── core/           # Centralized config & settings
│   │   ├── db/             # Database engine & session setup
│   │   ├── models/         # SQLAlchemy ORM models
│   │   ├── schemas/        # Pydantic request/response schemas
│   │   ├── services/       # Business logic services
│   │   ├── websocket/      # WebSocket connection managers
│   │   └── main.py         # FastAPI application entry point
│   ├── tests/              # Automated pytest suite
│   ├── pytest.ini
│   └── requirements.txt
├── streaming/
│   ├── data_generator.py   # Synthetic feedback event generator
│   ├── producer.py         # Kafka producer for raw feedback
│   ├── consumer.py         # Kafka consumer & pipeline orchestrator
│   └── ai_processor.py     # Groq LLM enrichment processor
├── frontend/
│   ├── src/
│   │   ├── components/     # Reusable UI components
│   │   ├── pages/          # Page-level views
│   │   ├── hooks/          # Custom React hooks
│   │   ├── services/       # API & WebSocket clients
│   │   ├── App.jsx
│   │   └── main.jsx
│   ├── index.html
│   ├── package.json
│   └── vite.config.js
├── infrastructure/         # Dockerfiles, Kafka/Postgres configs
├── docs/                   # Architecture & phase documentation
├── .env.example            # Environment variable template
├── .gitignore
├── docker-compose.yml      # Container orchestration (placeholder)
└── README.md
```

## Planned Architecture

1. **Synthetic Event Generation:** `streaming/data_generator.py` produces realistic synthetic customer feedback events.
2. **Ingestion (Kafka):** `streaming/producer.py` publishes raw events to the `raw-feedback` Kafka topic.
3. **AI Processing & Persistence:** `streaming/consumer.py` consumes raw events, calls `streaming/ai_processor.py` (Groq LLM) for sentiment, urgency, category, and summary extraction, persists the results to PostgreSQL via SQLAlchemy, and publishes enriched events to `analyzed-feedback`.
4. **Real-Time Delivery:** FastAPI exposes REST endpoints for historical queries and WebSockets for live dashboard updates.
5. **Visualization:** The React + Vite dashboard renders live metrics, sentiment trends, and incoming feedback streams.

## Local Setup Instructions

1. **Clone / open the repository** and copy `.env.example` to `.env` (never commit `.env`).
2. **Start Apache Kafka (KRaft) & Kafka UI:**
   ```powershell
   docker compose up -d
   docker compose ps
   ```
   - Kafka broker (host): `localhost:9092`
   - Kafka UI: [http://localhost:8080](http://localhost:8080)
   - Topics initialized automatically: `raw-feedback` (3 partitions), `analyzed-feedback` (3 partitions), `feedback-dlq` (1 partition).
   - See [Kafka Architecture Documentation](docs/kafka-architecture.md) for details on KRaft mode, listeners, and topic design.
   - To stop containers (preserving data): `docker compose down`
3. **Backend setup (Python 3.12):**
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r backend\requirements.txt
   ```
3. **Run FastAPI:**
   ```powershell
   .\.venv\Scripts\python.exe -m uvicorn backend.app.main:app --port 8000 --loop none
   ```
   > **Windows note:** `--loop none` (and omitting `--reload`) is required on Windows so `uvicorn` uses `WindowsSelectorEventLoopPolicy` configured in `backend/app/db/session.py` for `psycopg` 3 async. With `--reload` or without `--loop none`, `uvicorn` starts a `ProactorEventLoop` before importing the app, causing `/api/v1/database/health` to return `503 DATABASE_UNAVAILABLE`.
   Swagger UI will be available at `http://127.0.0.1:8000/docs`.
4. **Frontend setup:**
   ```powershell
   cd frontend
   npm install
   npm run dev
   ```
6. **Run Python Kafka Producer & Consumer (Phase 4):**
   Start the consumer in one terminal:
   ```powershell
   .\.venv\Scripts\python.exe -m streaming.consumer
   ```
   In a second terminal, publish 5 synthetic feedback events (or pass `--feedback` for a custom event):
   ```powershell
   .\.venv\Scripts\python.exe -m streaming.producer
   .\.venv\Scripts\python.exe -m streaming.producer --feedback "Custom feedback text" --customer-id "cust-999" --source "website"
   ```
7. **Run Continuous Live Data Generator (Phase 5):**
   ```powershell
   # Default fixed mode (2s interval, continuous until Ctrl+C)
   .\.venv\Scripts\python.exe -m streaming.data_generator

   # Custom fixed interval
   .\.venv\Scripts\python.exe -m streaming.data_generator --interval 1

   # Finite count with fixed interval
   .\.venv\Scripts\python.exe -m streaming.data_generator --count 20 --interval 0.5

   # Burst mode (requires finite --count)
   .\.venv\Scripts\python.exe -m streaming.data_generator --mode burst --count 100

   # Random interval mode
   .\.venv\Scripts\python.exe -m streaming.data_generator --mode random --min-interval 0.5 --max-interval 3
   ```
8. **Run automated tests:**
   ```powershell
   .\.venv\Scripts\python.exe -m pytest backend
   .\.venv\Scripts\python.exe -m pytest streaming
   ```

## Continuous Data Generator (Phase 5)

- **Purpose:** Simulates realistic, live customer feedback traffic into the `raw-feedback` Kafka topic without needing real user data. In upcoming phases, this stream will feed the Groq LLM enrichment consumer, PostgreSQL persistence, and WebSocket dashboard.
- **Supported Sources:** `website`, `mobile_app`, `email`, and `support_chat`, paired with 65 synthetic feedback templates across 10 domains (payments, technical issues, delivery, support, account access, product feedback, refunds, inquiries, security, and performance). No AI labels are attached to raw events.
- **Streaming Modes & Configurable Rates:**
  - `fixed`: Emits events at a steady `--interval` (default `2s` via `GENERATOR_INTERVAL_SECONDS`), scheduled with monotonic time.
  - `random`: Emits events at randomized delays between `--min-interval` and `--max-interval` (`0.5s..3s` by default).
  - `burst`: Emits a finite `--count` as fast as safely possible to test throughput and backpressure.
- **Producer Backpressure:** Reuses a single `FeedbackProducer` instance, servicing delivery callbacks via `poll(0)` without flushing after every event, and handling `BufferError` with bounded polling retries.
- **Consumer Lag & Delivery Metrics:** Logs periodic 10-second statistics and a final summary distinguishing locally queued (`pending`) events from broker-confirmed (`delivered`) and `failed` events. Stopping the consumer while the generator runs demonstrates Kafka message retention and consumer lag catching up upon restart.
- **Graceful Shutdown:** Pressing `Ctrl+C` exits the loop cleanly, runs a bounded `flush(timeout=10.0)`, and reports any undelivered messages.

## Backend API & Kafka Integration (Phase 6)

- **Architecture & Lifespan:** `backend/app/main.py` initializes a single process-wide `KafkaService` (reusing `streaming.producer.FeedbackProducer` and `confluent_kafka.admin.AdminClient`) inside FastAPI's `lifespan` context manager, exposing it via dependency injection (`app/api/dependencies.py`). If Kafka is temporarily unreachable at startup, the app starts in a degraded state (`GET /health` remains `200`, while Kafka endpoints return `503`).
- **Concurrency & Acknowledgement:** `KafkaService` runs a lightweight background `poll()` thread and maps each `publish_event()` call to an `asyncio.Future` resolved via `loop.call_soon_threadsafe()`. Route handlers never block the event loop and only return `202 Accepted` after broker-confirmed delivery.
- **Swagger UI:** Available at `http://127.0.0.1:8000/docs` when running from the project root (on Windows, pass `--loop none` without `--reload` so `psycopg` async uses `SelectorEventLoop`):
  ```powershell
  .\.venv\Scripts\python.exe -m uvicorn backend.app.main:app --port 8000 --loop none
  ```
- **API v1 Endpoints (`/api/v1`):**
  - `POST /api/v1/feedback` — Publish a single feedback event (`202 Accepted` with `event_id`, `topic`, `partition`, `offset`).
  - `POST /api/v1/feedback/batch` — Publish up to 100 events independently (`202` all delivered, `207` partial success, `503`/`504` if none delivered; non-atomic).
  - `GET /api/v1/kafka/health` — Live broker connectivity via `AdminClient` (`503` when unavailable).
  - `GET /api/v1/kafka/topics` — Partition, replica, and leader metadata for `raw-feedback`, `analyzed-feedback`, and `feedback-dlq`.
  - `GET /api/v1/kafka/metrics` — Process-local FastAPI producer counters (does not reflect external data generators or cluster-wide totals).
- **Error Handling & Correlation:** Centralized handlers return a consistent JSON envelope (`success`, `error.code`, `error.message`, `error.details`, `request_id`, `timestamp`) with `X-Request-ID` propagation. Retrying after a `504` timeout may create duplicate business events until end-to-end idempotency is added.
- **Quick PowerShell Test:**
  ```powershell
  Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/api/v1/feedback -ContentType "application/json" -Body '{"customer_id":"cust-101","feedback":"Great real-time speed!","source":"website"}'
  ```
- **Current Limitations:** No authentication (required for production), no Kafka AI consumer automation yet, no PostgreSQL persistence, and no WebSockets yet.

## Groq LLM Integration (Phase 7)

- **Configuration:** Set `GROQ_API_KEY` in `.env` (never commit `.env`). Default model is `GROQ_MODEL=openai/gpt-oss-20b` with `GROQ_RESPONSE_MODE=json_schema` (and `json_object` fallback), `GROQ_TEMPERATURE=0.1`, `GROQ_MAX_TOKENS=1024`, `GROQ_TIMEOUT_SECONDS=30`, `GROQ_MAX_RETRIES=3` (retries *after* the initial attempt; SDK retries disabled), and `GROQ_MAX_CONCURRENT_REQUESTS=2`.
- **Architecture & Reusability:** `GroqService` (`backend/app/services/groq_service.py`) manages a single reusable `AsyncGroq` client, an `asyncio.Semaphore` concurrency cap, bounded retries with exponential backoff + jitter (honoring `Retry-After`), and concurrency-safe metrics. `AIService` (`backend/app/services/ai_service.py`) builds versioned prompts (`streaming/prompts.py`), validates `AIAnalysis` (`streaming/schemas.py`), and attaches Python-generated metadata (`AnalyzedFeedbackEvent`) so Phase 8's Kafka consumer can reuse it directly.
- **Prompt Engineering & Structured Outputs:** Customer feedback is wrapped inside `<feedback>...</feedback>` delimiters and treated strictly as untrusted data; `AIAnalysis` enforces permitted enum values and `extra="forbid"`.
- **AI v1 Endpoints:**
  - `POST /api/v1/ai/analyze` — Analyze a single feedback message (`200 OK`).
  - `POST /api/v1/ai/analyze/batch` — Analyze up to 10 feedback messages concurrently (`200` all succeeded, `207` partial failure, `503` all failed).
  - `GET /api/v1/ai/health` — Bounded Models API check (`GET /models`, no paid inference; note that model listing does not guarantee inference success).
  - `GET /api/v1/ai/metrics` — Process-local request, retry, rate-limit, latency, and token totals (resets on restart).
- **Quick PowerShell Test:**
  ```powershell
  Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/api/v1/ai/analyze -ContentType "application/json" -Body '{"customer_id":"cust-101","feedback":"Great dashboard, though CSV export is broken.","source":"website"}'
  ```

## Real-Time Kafka AI Stream Processing (Phase 8)

- **Architecture:** `streaming/ai_processor.py` (`AIStreamProcessor`) consumes raw events from `raw-feedback` (`ai-processing-group`), runs bounded async Groq inference via `AIService`, publishes validated `AnalyzedFeedbackEvent` records to `analyzed-feedback` (keyed by `customer_id`), routes permanent payload/schema failures to `feedback-dlq`, and commits source offsets synchronously only after broker-confirmed downstream delivery.
- **Worker Commands:**
  ```powershell
  # Continuous mode (default latest offset when no committed offset exists)
  .\.venv\Scripts\python.exe -m streaming.ai_processor

  # Finite bounded runs & replay experiments
  .\.venv\Scripts\python.exe -m streaming.ai_processor --max-events 5
  .\.venv\Scripts\python.exe -m streaming.ai_processor --offset-reset earliest --max-events 5
  .\.venv\Scripts\python.exe -m streaming.ai_processor --group-id streamiq-ai-replay-demo --offset-reset earliest --max-events 5
  ```
- **Concurrency, Backpressure & Partition Ordering:** A dedicated consumer owner thread owns `poll()`, `pause()`, `resume()`, `commit()`, and `close()`. Each partition allows at most 1 in-flight event (`pause()` on dispatch, `resume()` on commit), keeping per-partition order while processing independent partitions concurrently. `max.poll.interval.ms` is set to `300000` (5 min) and the owner thread polls every `100ms` so long-running LLM calls do not trigger false rebalances.
- **Rate Limiting & Groq Quota:** `streaming/rate_limiter.py` enforces process-local `AI_MAX_REQUESTS_PER_MINUTE` (default `10`) and `AI_MAX_CONCURRENT_EVENTS` (default `2`), honoring `Retry-After` headers. Token-per-minute (TPM) limits are separate from RPM, and limits are process-local (not shared across multiple workers or FastAPI instances).
- **At-Least-Once Semantics & Duplicates:** Offsets are committed only after confirmed output or DLQ delivery. A crash after publishing to `analyzed-feedback` but before committing the source offset can produce duplicate analyzed events; `event_id` is preserved for future PostgreSQL deduplication in Phase 9.
- **Dead-Letter Handling & Failure Recovery:** Invalid JSON/schema payloads or `AIInvalidOutputError` publish a sanitized `DeadLetterEvent` to `feedback-dlq` before committing; temporary rate-limit/network outages or auth/config errors stop the worker without committing so valid events are not misrouted to DLQ.

## PostgreSQL Database Integration (Phase 9)

- **Docker & Networking:** `postgres:17.2-alpine` (`streamiq-postgres`) runs on `streamiq-network` with named volume `streamiq_postgres_data` and port `127.0.0.1:5432`. Host apps connect via `localhost:5432`, while future containerized services connect via `postgres:5432`. Optional pgAdmin is available under the `admin` profile (`docker compose --profile admin up -d`) at `http://127.0.0.1:5050`.
- **SQLAlchemy 2.x & Alembic:** Async `AsyncEngine` + `AsyncSession` with `psycopg` 3 (`backend/app/db/session.py`), `AnalyzedFeedback` model (`backend/app/models/analyzed_feedback.py`, `JSONB` keywords + 6 indexes), and Alembic migrations (`alembic/`).
  ```powershell
  # Start PostgreSQL and apply migrations
  docker compose up -d postgres
  .\.venv\Scripts\python.exe -m alembic upgrade head
  .\.venv\Scripts\python.exe -m alembic current
  ```
- **Idempotent Storage Consumer (`streaming/storage_consumer.py`):** Subscribes to `analyzed-feedback` (`streamiq-storage-group`, `earliest` offset reset), inserts via PostgreSQL `INSERT ... ON CONFLICT (event_id) DO NOTHING` (first-write-wins), commits the DB transaction **before** committing the Kafka offset, and routes permanently malformed analyzed payloads to `feedback-dlq` (`failure_stage=storage_validation`). Transient DB outages trigger bounded retries and stop without committing Kafka offsets.
  ```powershell
  .\.venv\Scripts\python.exe -m streaming.storage_consumer
  .\.venv\Scripts\python.exe -m streaming.storage_consumer --max-events 5
  ```
- **Historical & Analytics Endpoints (`/api/v1`):**
  - `GET /api/v1/feedback` (pagination, filtering, allowlisted `sort_by`, deterministic `event_id` tie-breaker) & `GET /api/v1/feedback/{event_id}`
  - `GET /api/v1/analytics/{overview,sentiment,categories,priorities,departments,trends,escalations,ai-performance}` (SQL aggregations over `event_timestamp`; `trends` zero-fills missing UTC buckets)
  - `GET /api/v1/database/health` (bounded `SELECT 1`, returns `503` when DB is unavailable)
- **PostgreSQL Integration Tests:**
  ```powershell
  $env:RUN_POSTGRES_TESTS="1"; .\.venv\Scripts\python.exe -m pytest backend/tests/test_postgres_integration.py -v
  ```
- **Current Limitations & Next Step:** Real-time WebSocket push to the React dashboard will be added in Phase 10.

## Real-Time WebSocket Integration (Phase 10)

- **Architecture:** `analyzed-feedback` → `LiveFeedbackConsumer` (`streaming/live_consumer.py`, `streamiq-dashboard-group`, `latest` offset reset) → bounded thread-safe handoff queue → `LiveStreamService` (`backend/app/services/live_stream_service.py`) → `ConnectionManager` (`backend/app/websocket/manager.py`) → `ws://127.0.0.1:8000/ws/feedback`.
- **Event Envelope & Types:** Every outbound message uses `{type, message_id, timestamp, schema_version, data}` supporting `connection_established`, `feedback_analyzed` (`fb:{event_id}`), `critical_alert` (`alert:{event_id}` when `priority == "critical"` or `requires_escalation`), `heartbeat`, `subscription_updated`, `stream_status`, `error`, and `pong`.
- **Client Subscriptions:** Send `{"type":"subscribe","filters":{"sentiments":["negative"],"priorities":["high","critical"]}}` (AND across fields, OR within fields) or `{"type":"clear_subscription"}`.
- **Heartbeats, Reconnection & Recovery:** Application-level JSON `heartbeat` frames run every `20s` (distinct from WebSocket protocol ping/pong frames); clients idle past `60s` are disconnected. Clients should reconnect with exponential backoff + jitter, refresh historical data from `GET /api/v1/feedback`, and deduplicate by `event_id`.
- **Slow Client Isolation & Backpressure:** Each client has a bounded `asyncio.Queue` (`100`) and dedicated sender task (`5s` send timeout); overflowing or timed-out clients are disconnected without blocking others. When the Kafka-to-asyncio handoff queue fills, `LiveFeedbackConsumer` pauses Kafka partitions and resumes once drained.
- **Offset Policy & Delivery Limitations:** Offsets commit after `LiveStreamService` accepts and dispatches the event (best-effort socket delivery; does not guarantee browser rendering or gap-free WebSocket replay).
- **Single-Worker & Scaling Note:** Run FastAPI with a single worker (`--workers 1`). Multiple FastAPI instances sharing `streamiq-dashboard-group` receive different partitions; horizontal scaling in production requires a shared fan-out layer (e.g., Redis Pub/Sub).
- **Security Note:** Local synthetic-data POC without auth/TLS; browser `Origin` is validated against `WEBSOCKET_ALLOWED_ORIGINS` (production requires auth, TLS, and tenant isolation).
- **Monitoring & Dev Test Client:**
  - `GET /api/v1/websocket/health` and `GET /api/v1/websocket/stats`
  - Dev-only test page: `http://127.0.0.1:8000/ws-test` ([docs/websocket-test.html](docs/websocket-test.html))
  - Integration test: `$env:RUN_WS_KAFKA_TESTS="1"; .\.venv\Scripts\python.exe -m pytest backend/tests/test_websocket_kafka_integration.py -v`

## React Live Monitoring Dashboard (Phase 11)

- **Stack:** React 18, Vite 5, Tailwind CSS 3, React Router v6, TanStack Query v5, Recharts, Lucide React, Vitest + React Testing Library.
- **Routes:** `/` (Overview), `/live` (Live Stream), `/feedback` (Feedback Explorer), `/ai-insights` (AI Insights), `/system-health` (System Health), `/submit-feedback` (Submit Feedback).
- **Environment (`frontend/.env`):** Public `VITE_*` variables only (`VITE_API_BASE_URL`, `VITE_WS_URL`, `VITE_MAX_LIVE_EVENTS=500`, `VITE_ANALYTICS_REFRESH_MS=10000`, `VITE_HEALTH_REFRESH_MS=15000`, `VITE_WS_RECONNECT_MAX_MS=30000`). Never place secrets in `VITE_*` variables.
- **WebSocket & State Architecture:** `WebSocketProvider` maintains one StrictMode-safe WebSocket per tab, sends `heartbeat_ack` on `heartbeat`, reconnects with exponential backoff + jitter, deduplicates events by `event_id` (bounded to 500) and alerts by `message_id`, and reconciles REST queries on connect/reconnect.
- **Commands:**
  ```powershell
  cd frontend
  npm run dev     # http://localhost:5173
  npm test        # Vitest unit tests
  npm run build   # Production bundle
  ```
- **Known Limitations:** Standalone `ai_processor` / `storage_consumer` HTTP worker endpoints and `P50`/`P99` latency percentiles are not yet exposed by the backend and display `Not available` in the UI.

## Streaming Design (Phase 4)

- **Message Keys (`customer_id`):** Events are keyed by `customer_id` (UTF-8 bytes) so all feedback from the same customer lands on the same Kafka partition, preserving per-customer ordering while distributing load across the 3 partitions of `raw-feedback`.
- **Serialization & Deserialization:** `FeedbackEvent` in `streaming/schemas.py` uses Pydantic v2 (`model_dump_json()` / `model_validate_json()`) to serialize and validate UTF-8 JSON payloads with UUID `event_id` and timezone-aware UTC `timestamp`.
- **Idempotent Producer & Delivery Callbacks:** `FeedbackProducer` configures `acks=all`, `enable.idempotence=True`, `compression.type=snappy`, and `delivery.timeout.ms=30000`. It uses `on_delivery` callbacks served via `poll()` and bounded `flush()` to verify broker persistence (logging topic, partition, offset, and `event_id`).
- **Consumer Polling & Manual Offset Commits:** `FeedbackConsumer` uses `enable.auto.commit=False` and `enable.auto.offset.store=False`, committing offsets synchronously (`commit(message=msg, asynchronous=False)`) only after `process_event()` succeeds.
- **Consumer Groups:** Phase 4 uses `streamiq-demo-consumer-group` so testing does not advance offsets for the future `ai-processing-group`.
- **Current Limitations & Future Improvements:** In Phase 4, invalid or failed messages stop the consumer without committing the offset; retry policies, dead-letter queue (`feedback-dlq`) routing, continuous synthetic generation, Groq LLM enrichment, PostgreSQL persistence, and WebSocket broadcasting will be added in upcoming phases.

## Reliability, Monitoring & Observability (Phase 12)

- **Reliability Patterns:** Centralized failure classification, single-layer bounded exponential backoff + jitter (`RETRY_BASE_DELAY_SECONDS`, `RETRY_MAX_DELAY_SECONDS`, `RETRY_MAX_ELAPSED_SECONDS`), process-local async circuit breaker (`AsyncCircuitBreaker` with Kafka partition pause/resume), standardized `DeadLetterEvent` v1.1 + read-only/dry-run CLI (`python -m streaming.dlq_handler`), and secret-redacted text/JSON logging (`LOG_FORMAT`). See [Reliability Architecture](docs/reliability.md).
- **Prometheus & Grafana:**
  - FastAPI `/metrics` (`8000`), AI worker `/metrics` (`9101`), Storage consumer `/metrics` (`9102`), plus `ConsumerLagMonitor` (`GET /api/v1/monitoring/consumer-lag`) and `/api/v1/monitoring/{overview,services,ai-worker,dlq}`.
  - Docker Compose adds `prometheus` (`http://localhost:9090`) and `grafana` (`http://localhost:3000`) with alert rules (`infrastructure/prometheus/alert_rules.yml`) and auto-provisioned dashboards. See [Monitoring Architecture](docs/monitoring.md).
- **Load Testing (Mocked AI Inference):**
  ```powershell
  .\.venv\Scripts\python.exe -m scripts.load_test --events 50 --rate 25 --concurrency 5
  ```

## Full Docker Compose & Testing (Phase 13)

- **Start complete containerized stack (Mock AI mode by default):**
  ```powershell
  docker compose up --build -d
  ```
- **Publish 5 synthetic events on-demand:**
  ```powershell
  docker compose --profile generator run --rm data-generator
  ```
- **Access:** React Dashboard `http://localhost:5173`, FastAPI `http://localhost:8000`, Kafka UI `http://localhost:8080`, Prometheus `http://localhost:9090`, Grafana `http://localhost:3000`.
- See [Docker Deployment Guide](docs/docker-deployment.md) and [Testing Guide](docs/testing.md).

## Git Branching, Security & Roadmap

- **Branching Strategy:** `main` (stable deployment branch), `develop` (ongoing integration), and short-lived feature/fix branches (e.g., `feature/cloud-deployment`, `feature/user-authentication`, `fix/websocket-reconnection`).
- **Security Considerations:** Never commit `.env`, API keys, or database passwords. Production deployment requires authentication, TLS/WSS termination, external secret management, and network firewalling.
- **Phase 15 (AWS EC2 Deployment):** See [AWS EC2 Deployment Guide](docs/aws-deployment.md), `docker-compose.prod.yml`, and `.env.production.example`.
- **Phase 16 (Upcoming):** Manager Documentation & Presentation — executive walkthrough and demo guide.
