#!/usr/bin/env bash
# Hourly batch path: bootstrap dims (once) -> silver -> scd2 -> facts -> gold -> dq -> optimize
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

run_job() {
  local module="$1"
  echo "==> python -m ${module}"
  docker compose --profile spark run --rm spark python3 -m "${module}"
}

if [[ ! -d data/delta/dim_product ]]; then
  run_job jobs.bootstrap_dims
else
  echo "==> dim_product exists — skipping bootstrap_dims (pass FORCE_BOOTSTRAP=1 to rebuild)"
  if [[ "${FORCE_BOOTSTRAP:-0}" == "1" ]]; then
    run_job jobs.bootstrap_dims
  fi
fi

run_job jobs.silver
run_job jobs.dims_scd2
run_job jobs.facts
run_job jobs.gold
run_job jobs.dq_checks
run_job jobs.optimize_tables

echo "Batch pipeline complete."
