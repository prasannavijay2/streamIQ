# StreamIQ Testing Guide (Phase 13)

## 1. Test Layers
- **Python Unit & API Tests:** Mock external Groq/Kafka/DB dependencies; test schemas, failure classification, retries, circuit breaker, DLQ, lag monitor, FastAPI routes, and PostgreSQL `/api/v1/database/health`.
- **Streaming Unit Tests:** Verify `AIStreamProcessor`, `FeedbackStorageConsumer`, `DeadLetterHandler`, and `DataGenerator` offset/retry/DLQ safety.
- **Frontend Unit Tests (Vitest + RTL):** Verify rendering, WebSocket lifecycle, deduplication, pause/resume, alerts, monitoring states, mock vs groq indicator, and theme toggle.
- **Isolated Integration & E2E Stack (`docker-compose.test.yml`):** Uses project `streamiq-test` with separate volumes, ports (`15173`, `18000`, `19092`, `15432`), and `AI_PROVIDER=mock`.

## 2. Commands (from project root)
- **Python unit & API tests:**
  ```powershell
  .\.venv\Scripts\python.exe -m pytest backend\tests\test_ai_v1.py backend\tests\test_api_v1.py backend\tests\test_health.py backend\tests\test_phase12_reliability.py backend\tests\test_phase13_mock_ai_and_config.py backend\tests\test_storage_and_analytics.py backend\tests\test_websocket.py -v
  ```
- **Streaming tests:**
  ```powershell
  .\.venv\Scripts\python.exe -m pytest streaming -v
  ```
- **Frontend tests & build:**
  ```powershell
  Set-Location frontend; npm test; npm run build
  ```
- **Controlled synthetic load test (mocked AI):**
  ```powershell
  .\.venv\Scripts\python.exe -m scripts.load_test --events 50 --rate 25 --concurrency 5
  ```
- **Isolated E2E test stack:**
  ```powershell
  docker compose -f docker-compose.test.yml up --build -d
  docker compose -f docker-compose.test.yml down -v
  ```
  *(Note: Only use `-v` on `docker-compose.test.yml`, never on the main `docker-compose.yml`.)*
