#!/usr/bin/env bash
# One-shot local bootstrap after Docker Desktop is installed.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

echo "==> Creating Python venv for generator/tests"
python3 -m venv .venv
# shellcheck disable=SC1091
source .venv/bin/activate
pip install -U pip
pip install -r requirements.txt

echo "==> Seeding product/customer/date catalog"
python -m generator.seed_catalog

echo "==> Starting Kafka (native, low memory)"
docker compose up -d kafka

echo "==> Waiting for Kafka on localhost:9092"
for i in {1..30}; do
  if python - <<'PY'
try:
    from kafka import KafkaAdminClient
    c = KafkaAdminClient(bootstrap_servers="localhost:9092", request_timeout_ms=2000)
    c.close()
    raise SystemExit(0)
except Exception:
    raise SystemExit(1)
PY
  then
    echo "Kafka is up"
    break
  fi
  sleep 2
  if [[ $i -eq 30 ]]; then
    echo "Kafka did not become ready in time" >&2
    exit 1
  fi
done

echo "==> Building Spark image (first time can take several minutes)"
docker compose --profile spark build spark

echo "Bootstrap complete."
echo "Next:"
echo "  1) source .venv/bin/activate"
echo "  2) python -m generator.producer --duration 180"
echo "  3) ./scripts/run_bronze.sh"
echo "  4) ./scripts/run_batch.sh"
