#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.prod.yml}"
ENV_FILE="${ENV_FILE:-.env.production}"

echo "==> Checking container status..."
docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" ps

echo "==> Waiting for backend liveness..."
for i in $(seq 1 20); do
  if docker exec streamiq-prod-backend python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=3)" >/dev/null 2>&1; then
    echo "Backend /health: OK"
    break
  fi
  if [[ "$i" -eq 20 ]]; then
    echo "ERROR: Backend /health did not become ready." >&2
    exit 1
  fi
  sleep 3
done

echo "==> Checking PostgreSQL health endpoint via backend..."
docker exec streamiq-prod-backend python -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8000/api/v1/database/health', timeout=5).read().decode())"

echo "==> Checking AI worker & storage worker metrics endpoints..."
docker exec streamiq-prod-ai-worker python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9101/metrics', timeout=3); print('AI worker metrics: OK')"
docker exec streamiq-prod-storage-worker python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9102/metrics', timeout=3); print('Storage worker metrics: OK')"

echo "==> Checking frontend loopback proxy (127.0.0.1:8081)..."
curl -fsS -o /dev/null http://127.0.0.1:8081/health && echo "Frontend Nginx -> Backend /health: OK"
