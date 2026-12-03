#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <git-commit-or-tag>" >&2
  exit 1
fi

TARGET_REF="$1"
echo "==> Rolling back code to ${TARGET_REF} (preserving all Docker volumes and Kafka offsets)..."
git fetch --tags origin
git checkout "$TARGET_REF"

"$(dirname "$0")/deploy.sh"
