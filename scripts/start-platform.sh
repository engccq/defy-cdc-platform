#!/usr/bin/env bash
# Start single-host infrastructure only. Provision the management DB and
# deploy the API/UI separately. Never stop an active cluster to install JARs.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
: "${FLINK_HOME:?Set FLINK_HOME for Flink 1.20.5}"
: "${JAVA_HOME:?Set JAVA_HOME for JDK 11}"
export PATH="$JAVA_HOME/bin:$PATH"
docker compose --env-file "${PLATFORM_ENV_FILE:-$ROOT/.env}" -f "$ROOT/deploy/docker-compose.yml" up -d
if curl -fsS --max-time 3 "${FLINK_REST_URL:-http://127.0.0.1:8081}/overview" >/dev/null; then
  echo 'Flink is already running; connector changes require a planned rollout.'
else
  "$ROOT/scripts/install-flink-libs.sh"
  "$FLINK_HOME/bin/start-cluster.sh"
fi
