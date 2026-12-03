#!/usr/bin/env bash
set -euo pipefail

BACKUP_DIR="${BACKUP_DIR:-./backups}"
CONTAINER="${POSTGRES_CONTAINER:-streamiq-prod-postgres}"
DB_NAME="${POSTGRES_DB:-streamiq}"
DB_USER="${POSTGRES_USER:-streamiq}"

mkdir -p "$BACKUP_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_FILE="${BACKUP_DIR}/streamiq_${STAMP}.sql.gz"

echo "==> Creating compressed PostgreSQL backup at ${OUT_FILE}..."
docker exec "$CONTAINER" pg_dump -U "$DB_USER" -d "$DB_NAME" --no-owner --no-acl | gzip > "$OUT_FILE"

echo "==> Pruning local backups older than 7 days..."
find "$BACKUP_DIR" -name "streamiq_*.sql.gz" -type f -mtime +7 -delete
echo "Backup complete: ${OUT_FILE}"
