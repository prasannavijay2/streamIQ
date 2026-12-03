#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.prod.yml}"
ENV_FILE="${ENV_FILE:-.env.production}"
PROFILES="${PROFILES:-}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "ERROR: $ENV_FILE not found. Copy .env.production.example to $ENV_FILE and set secrets." >&2
  exit 1
fi

echo "==> Validating production Compose configuration..."
docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" $PROFILES config --quiet

echo "==> Building StreamIQ images on $(uname -m)..."
docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" $PROFILES build

echo "==> Starting Kafka & PostgreSQL..."
docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" up -d kafka postgres

echo "==> Running idempotent Kafka topic init & Alembic migrations..."
docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" up --abort-on-container-exit kafka-init db-migrate

echo "==> Starting StreamIQ backend, workers, and frontend..."
docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" $PROFILES up -d --remove-orphans

"$(dirname "$0")/health-check.sh"
