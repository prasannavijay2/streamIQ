# StreamIQ Docker Deployment Guide (Phase 13)

## 1. Container Architecture
StreamIQ uses a **shared Python 3.12-slim image** (`Dockerfile.python`, non-root user `streamiq`) for `db-migrate`, `backend`, `ai-worker`, `storage-worker`, and the on-demand `data-generator`, paired with a **multi-stage React + Nginx unprivileged image** (`frontend/Dockerfile`) and `infrastructure/nginx/nginx.conf`.

```
Browser (localhost:5173)
  └── Nginx (frontend:8080)
        ├── /          ──▶ React SPA static build (try_files SPA fallback)
        ├── /api/      ──▶ http://backend:8000 (FastAPI single worker)
        ├── /ws/       ──▶ ws://backend:8000 (WebSocket Upgrade + 3600s read timeout)
        ├── /health    ──▶ http://backend:8000/health
        └── /metrics   ──▶ http://backend:8000/metrics
```

- **Internal Service Discovery:** `KAFKA_BOOTSTRAP_SERVERS=kafka:29092`, `DATABASE_URL=postgresql+psycopg://streamiq:...@postgres:5432/streamiq`, `PROMETHEUS_URL=http://prometheus:9090`.
- **Single Uvicorn Worker:** `backend` intentionally runs with 1 worker because `ConnectionManager` and `LiveFeedbackConsumer` hold WebSocket state in-process.
- **Database Migrations:** `db-migrate` runs `python -m alembic upgrade head` once after `postgres` is healthy; `backend` and `storage-worker` wait for `service_completed_successfully`.

## 2. Mock AI Mode vs Groq AI Mode
- **Default (`DOCKER_AI_PROVIDER=mock`):** `docker compose up --build -d` starts `backend` and `ai-worker` in deterministic mock mode (`model_name="mock-deterministic"`), requiring zero Groq API calls.
- **Live Groq Mode:** Set `DOCKER_AI_PROVIDER=groq` with a valid `GROQ_API_KEY` in `.env`, then restart `backend` and `ai-worker`. Groq mode never silently falls back to mock mode.

## 3. Common Windows PowerShell Commands
- **Build & start (Mock AI mode):** `docker compose up --build -d`
- **Start in Live Groq mode:** `$env:DOCKER_AI_PROVIDER="groq"; docker compose up --build -d`
- **View status & health:** `docker compose ps`
- **View logs:** `docker compose logs -f backend ai-worker storage-worker`
- **Publish 5 synthetic events on-demand:** `docker compose --profile generator run --rm data-generator`
- **Stop safely (preserves all data):** `docker compose stop`
- **Restart:** `docker compose restart`
- **Stop & remove containers (preserves named volumes):** `docker compose down`
- **NEVER run `docker compose down -v` on the main stack** — `-v` deletes `streamiq_kafka_data`, `streamiq_postgres_data`, `streamiq_prometheus_data`, and `streamiq_grafana_data`.

## 4. Production Limitations
Local Docker Compose is for development/demo only; production requires authentication, TLS termination, external secret management, automated backups, and network firewalling.

## 5. Interview Summary
"We package all Python services into one reproducible `python:3.12.9-slim` image with a non-root user and separate Compose commands, and serve the React build behind an unprivileged Nginx reverse proxy that handles SPA routing, `/api` REST proxying, and `/ws` WebSocket upgrades with Docker DNS re-resolution."
