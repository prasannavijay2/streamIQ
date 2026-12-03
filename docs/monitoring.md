# StreamIQ Observability & Monitoring Architecture (Phase 12)

## 1. Multi-Process Prometheus Architecture
FastAPI, the AI stream processor, and the storage consumer run as **separate OS processes**. Each process exposes its own `/metrics` endpoint:
- **FastAPI:** `http://localhost:8000/metrics` (includes HTTP metrics, FastAPI Kafka/Groq/WS metrics, and Kafka consumer lag gauges).
- **AI Worker (`streaming.ai_processor`):** `http://localhost:9101/metrics` (`AI_METRICS_PORT`).
- **Storage Consumer (`streaming.storage_consumer`):** `http://localhost:9102/metrics` (`STORAGE_METRICS_PORT`).

Prometheus (`prom/prometheus:v2.55.1` in `docker-compose.yml`) scrapes all three via `host.docker.internal` (`infrastructure/prometheus/prometheus.yml`) with 7-day retention (`streamiq_prometheus_data` volume).

## 2. Key Prometheus Metrics (Bounded Labels Only)
- `streamiq_http_requests_total{method,route,status_code}`, `streamiq_http_request_duration_seconds`
- `streamiq_kafka_publish_total{service,topic,outcome}`
- `streamiq_ai_processing_total{service,outcome}`, `streamiq_ai_inference_duration_seconds{service,model}`
- `streamiq_ai_retries_total{service,category}`, `streamiq_ai_rate_limits_total{service}`, `streamiq_ai_tokens_total{service,token_type}`
- `streamiq_circuit_breaker_state{service,breaker}` (`0=closed, 1=half_open, 2=open`)
- `streamiq_dlq_published_total{service,stage,error_code}`
- `streamiq_kafka_consumer_lag{group,topic,partition}`, `streamiq_kafka_consumer_group_total_lag{group}`
- `streamiq_db_inserts_total{outcome}`, `streamiq_db_write_duration_seconds`
- `streamiq_websocket_connections_active`, `streamiq_websocket_broadcast_total{outcome}`, `streamiq_queue_size{service,queue_name}`
- `streamiq_worker_uptime_seconds{service}`, `streamiq_worker_in_flight_events{service}`, `streamiq_worker_events_processed_total{service,outcome}`

## 3. Consumer Lag Monitoring
`ConsumerLagMonitor` (`backend/app/services/lag_monitor.py`) polls `AdminClient` every `CONSUMER_LAG_POLL_INTERVAL_SECONDS=15` in a background thread without modifying offsets. Missing committed offsets are reported as `unknown` (`None`), never `0`.

## 4. Grafana & Alert Rules
- **Grafana (`grafana/grafana:11.3.1`):** `http://localhost:3000` (credentials via `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` in `.env`). Auto-provisioned datasource (`http://prometheus:9090`) and **StreamIQ Observability & Reliability** dashboard.
- **Prometheus Alert Rules (`infrastructure/prometheus/alert_rules.yml`):** Target down, sustained high consumer lag, elevated AI failure rate, circuit breaker open, increasing DLQ rate, high AI P95 latency, and storage write failures. *Note: Alerts are evaluated in Prometheus UI (`http://localhost:9090/alerts`); external email/Slack/SMS notifications require Alertmanager (not configured in this POC).*

## 5. FastAPI Monitoring Endpoints
- `GET /metrics`
- `GET /api/v1/monitoring/overview`
- `GET /api/v1/monitoring/consumer-lag`
- `GET /api/v1/monitoring/services`
- `GET /api/v1/monitoring/ai-worker`
- `GET /api/v1/monitoring/dlq`

## 6. Simple Interview Explanation
"Each StreamIQ worker runs in its own Python process and exposes a lightweight `/metrics` endpoint. Prometheus scrapes FastAPI (`8000`), the AI worker (`9101`), and the storage worker (`9102`) every 15 seconds, while Grafana visualizes throughput, P50/P95/P99 latency, circuit breaker state, and Kafka lag. FastAPI's `/api/v1/monitoring/*` endpoints query Prometheus and Kafka AdminClient so the React dashboard shows true cross-process health without guessing or faking worker numbers."
