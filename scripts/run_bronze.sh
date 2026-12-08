#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# Default: one-shot availableNow drain (reliable on 8 GB). Pass a number for timed mode.
MODE="${1:-once}"
echo "Running bronze (Kafka INTERNAL kafka:29092) mode=${MODE}"
if [[ "${MODE}" == "once" ]]; then
  docker compose --profile spark run --rm spark \
    python3 -m jobs.bronze_stream --bootstrap kafka:29092 --once
else
  docker compose --profile spark run --rm spark \
    python3 -m jobs.bronze_stream --bootstrap kafka:29092 --duration "${MODE}"
fi
