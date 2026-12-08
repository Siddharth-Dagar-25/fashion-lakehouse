# Real-Time Fashion E-commerce Lakehouse

**GitHub:** https://github.com/Siddharth-Dagar-25/fashion-lakehouse

Fashion retail data platform portfolio project (100% free stack):

- **Kafka** (`apache/kafka-native`) — clickstream, orders, product/customer updates
- **Spark Structured Streaming + Delta Lake** — bronze → silver → gold medallion
- **SCD Type 2** dims + **partition-pruned Delta MERGE** for late returns/RTO
- **EORS traffic skew** (Roadster / HRX / H&M) for Spark tuning demos
- **Airflow** DAG (optional profile) + **Databricks Free Edition** live dashboard later

Full design: [`PROJECT_PLAN.md`](PROJECT_PLAN.md)

## Architecture

```text
Faker producer → Kafka → Bronze (streaming)
                      ↓
            Silver (batch, broadcast dim_product)
                      ↓
         SCD2 dims + fact_orders MERGE (returns)
                      ↓
     Gold (GMV vs Net Revenue, funnel, top styles)
                      ↓
              DQ checks → Airflow / Databricks Job
```

## Prerequisites

| Tool | Required now? | Notes |
|---|---|---|
| **Docker Desktop** | **Yes** | Installed (v4.24.2 for macOS 12 Monterey). Allocate **~5 GB RAM** in Docker Desktop settings. |
| Python 3.12 | Yes | Generator + unit tests |
| Databricks Free Edition | Later | Only for the live dashboard phase — no credit card |

## Quick start (after Docker Desktop is running)

```bash
cd fashion-lakehouse
chmod +x scripts/*.sh
./scripts/bootstrap.sh

# Terminal A — produce events to localhost:9092
source .venv/bin/activate
python -m generator.producer --duration 180

# Terminal B — stream Kafka → Delta bronze
./scripts/run_bronze.sh 180

# Batch path: silver → SCD2 → facts → gold → DQ → optimize
./scripts/run_batch.sh
```

Airflow UI (optional, heavier on 8 GB — run when Kafka/Spark are stopped):

```bash
docker compose --profile airflow up -d
# http://localhost:8080  admin / admin
```

## Project layout

| Path | Purpose |
|---|---|
| `generator/` | Seed catalog + Kafka producer (EORS skew, returns/RTO) |
| `jobs/` | Spark bronze / silver / SCD2 / facts / gold / DQ / optimize |
| `dags/` | Airflow hourly DAG |
| `tuning/` | Benchmarks + `RESULTS.md` for resume numbers |
| `databricks/` | Free Edition port notes |
| `tests/` | Pytest (no Spark required) |

## Accounts you may need later

1. **Docker Hub** — optional; Docker Desktop can pull public images without login for these images.
2. **Databricks Free Edition** — when we reach that phase, create an account and share the **workspace URL** (keep the personal access token in a local `.env`, not in chat).

No AWS/GCP billing required for this project.
