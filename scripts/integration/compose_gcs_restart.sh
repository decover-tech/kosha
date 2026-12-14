#!/usr/bin/env bash
# Restart one kosha service of the GCS integration stack (#816).
set -euo pipefail
service=${1:?usage: compose_gcs_restart.sh <kosha-ingest|kosha-query> [--wipe]}
wipe=${2:-}
compose=(docker compose -f scripts/integration/docker-compose.gcs.yml)
case "$service" in
  kosha-ingest) volume=kosha-gcs_ingest-gcs-data ;;
  kosha-query) volume=kosha-gcs_query-gcs-data ;;
  *) echo "unknown service $service" >&2; exit 2 ;;
esac
"${compose[@]}" rm --stop --force "$service"
if [ "$wipe" = "--wipe" ]; then
  docker volume rm --force "$volume"
fi
"${compose[@]}" up -d --no-deps "$service"
