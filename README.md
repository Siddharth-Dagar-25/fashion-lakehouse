# Real-Time Fashion E-commerce Lakehouse

End-to-end **fashion retail** data platform: live event streams into a **medallion Delta Lakehouse**, with **SCD Type 2** dimensions, late **returns / RTO / refunds**, **GMV vs Net Revenue** gold metrics, **Airflow** orchestration, and a **Databricks** port path.

**Repo:** https://github.com/Siddharth-Dagar-25/fashion-lakehouse  
**AI/BI dashboard:** [Fashion Lakehouse — GMV vs Net](https://dbc-8b2fa1c9-b027.cloud.databricks.com/dashboardsv3/01f1f369162f1dee91682cbdccb86b1c/published?o=7474650657813311) (Databricks Free Edition login)

---

## Highlights

- **Kafka** (`apache/kafka-native`, KRaft) — clickstream, orders, product/customer CDC-style updates  
- **Spark Structured Streaming → Delta Lake** — bronze → silver → gold medallion  
- **Star schema** with **SCD Type 2** dims via Delta **MERGE**  
- Partition-pruned upserts for late **return / RTO / refund** events  
- **EORS-style traffic skew** (Roadster / HRX / H&M) for join and skew tuning demos  
- Stream-static **broadcast joins** on product dimensions  
- Automated **data quality** gates before gold publish  
- **Airflow** DAG (optional compose profile) + **Databricks** (Unity Catalog / Jobs / AI/BI) notes  

Measured Spark tuning (1.5M orders / 2M clicks, 65% EORS skew): see [`tuning/RESULTS.md`](tuning/RESULTS.md) — broadcast **3.8×**, AQE skew **3.5×**, shuffle/AQE **17×**, pruned MERGE **3.9×**, ZORDER **1.4×**.

Full design notes: [`PROJECT_PLAN.md`](PROJECT_PLAN.md)

---

## Architecture

```text
Faker producer → Kafka (clickstream / orders / dims)
                      │
                      ▼
            Bronze (Structured Streaming, availableNow)
                      │
                      ▼
            Silver (batch + broadcast dim_product)
                      │
                      ▼
         SCD2 dims + fact_orders MERGE (returns/RTO)
                      │
                      ▼
     Gold (GMV vs Net Revenue, funnel, top styles)
                      │
                      ▼
         DQ checks → Airflow / Databricks Job
```

---

## Tech stack

| Layer | Tools |
|---|---|
| Streaming | Apache Kafka, Spark Structured Streaming |
| Storage / table format | Delta Lake, Parquet |
| Compute | PySpark / Spark SQL, Databricks |
| Modeling | Star schema, Fact / Dimension, SCD1/2, Medallion |
| Orchestration | Apache Airflow |
| Local ops | Docker Compose, Python 3.12 |

---

## Prerequisites

| Tool | Required? | Notes |
|---|---|---|
| **Docker Desktop** | Yes | ~5 GB RAM allocated helps on 8 GB hosts |
| Python 3.12 | Yes | Generator + unit tests |
| Databricks Free Edition | Optional | Cloud lakehouse / AI/BI phase |

---

## Quick start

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

Airflow UI (optional — heavier; prefer when Kafka/Spark are stopped):

```bash
docker compose --profile airflow up -d
# http://localhost:8080  — admin / admin
```

Copy `.env.example` → `.env` if you add Databricks tokens or extra secrets. Never commit `.env`.

---

## Project layout

| Path | Purpose |
|---|---|
| `generator/` | Seed catalog + Kafka producer (EORS skew, returns/RTO) |
| `jobs/` | Spark bronze / silver / SCD2 / facts / gold / DQ / optimize |
| `dags/` | Airflow hourly DAG |
| `tuning/` | Benchmarks + `RESULTS.md` |
| `databricks/` | Free Edition port notes |
| `tests/` | Pytest (no Spark cluster required) |
| `docker/` | Spark image extras |
| `config/` | Shared config |

---

## Data & quality

- **Bronze:** raw Kafka JSON, append-only Delta  
- **Silver:** cleaned orders/events joined to product dims  
- **Gold:** GMV vs Net Revenue, conversion funnel, top styles  
- **DQ:** row counts, null keys, revenue sanity, freshness-style checks  

---

## License

Portfolio project. Sample brands in the generator are for synthetic traffic skew only.
