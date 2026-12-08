---
name: Fashion Lakehouse Project
overview: "Build one end-to-end portfolio project on 100% free resources: a Myntra-style fashion e-commerce lakehouse. Kafka events (including late-arriving returns/RTOs and EORS brand skew) stream through Spark into Delta Lake bronze, silver and gold tables, with SCD2 dimensions, stream-static broadcast enrichment, Delta MERGE upserts, data quality checks and Airflow orchestration. The pipeline runs locally in Docker (sized for an 8 GB Mac), the batch layer is ported to Databricks Free Edition (Unity Catalog Volumes, Jobs, AI/BI Dashboard), and documented Spark tuning experiments supply real numbers for the resume."
todos:
  - id: stack
    content: Docker Compose stack (apache/kafka-native KRaft, Spark+Delta, Airflow) sized for 8 GB; seed catalog + event generator with EORS brand skew and return/RTO lifecycle
    status: pending
  - id: bronze
    content: Structured Streaming Kafka -> Delta bronze with checkpoints
    status: pending
  - id: silver-gold
    content: Batch silver (quarantine + stream/static-style broadcast join), SCD2 dims via MERGE, star-schema facts with return/RTO MERGE, gold GMV vs Net Revenue aggregates, pytest tests
    status: pending
  - id: dq-airflow
    content: Data quality checks table (including GMV >= Net Revenue invariants) and Airflow hourly DAG with retries, backfills, alerts
    status: pending
  - id: tuning
    content: Run 5 tuning experiments on skewed EORS dataset, record timings and explain plans in RESULTS.md
    status: pending
  - id: databricks
    content: Port SCD2 + return MERGE + gold to Databricks Free Edition notebooks, Job, and AI/BI dashboard
    status: pending
  - id: docs-ci
    content: README with diagram and results, demo GIF, GitHub Actions CI, push to GitHub
    status: pending
  - id: resume
    content: Uncomment and fill project block in Resume/main.tex with real numbers; add Spark/Kafka/Databricks/Delta to Skills
    status: pending
isProject: false
---

# Real-Time Fashion E-commerce Lakehouse (100% Free Stack)

## Why one project
Every piece feeds the next: Kafka produces fashion clickstream, order, and late-arriving return events; Spark lands and enriches them in Delta; Airflow runs the batch layers; and you tune those same Spark jobs. In an interview it's one cohesive story: "I built a lakehouse for a Myntra-style store handling flash-sale traffic skew and post-delivery return/RTO accounting."

## Review notes (incorporated)
Your additions are good and more Myntra-specific. Keep them, with these constraints so the project stays buildable on 8 GB and defensible in interviews:

1. **Bootstrap before enrichment.** Seed `dim_product` / `dim_customer` (and optionally `dim_date`) before Silver enrichment. Without a seed catalog, the broadcast join has nothing to join to on day 0.
2. **Clarify streaming vs batch.** Bronze is continuous Structured Streaming. Silver → dims → facts → gold → DQ are **hourly batch** jobs orchestrated by Airflow (reading new bronze partitions). That keeps RAM predictable and matches the DAG. The Silver enrichment is still the same Spark pattern (broadcast join of a small static dim onto a large fact/event set); you can call it "stream-static style" in interviews without running Silver as a continuous stream.
3. **`is_current` enrichment is intentional.** Enriching clicks with `dim_product WHERE is_current = true` is fine for a portfolio. Point-in-time / as-of SCD2 joins are harder and optional later. Be ready to say why you chose current attributes.
4. **Align return latency with MERGE prune window.** If fact MERGE uses `order_date >= current_date() - 30`, the generator must only emit returns/RTOs within ~30 days of `order_date`. Otherwise pruned MERGEs silently miss late events. Prefer a **45–60 day** prune window if you want a more realistic fashion return lag.
5. **Z-ORDER column choice.** Prefer `ZORDER BY (style_id)` or `(product_id)`, not `(event_date, brand_id)`. `brand_id` is low-cardinality (weak data skipping); if `event_date` / `order_date` is already a partition column, do not Z-ORDER on it.
6. **Scope discipline.** Domain fidelity (EORS, RTO, GMV vs Net) is a strength. Do not expand into payments, inventory, or multi-warehouse logistics in v1.

## Architecture

```mermaid
flowchart LR
    Seed["Seed catalog: dim_product, dim_customer, dim_date"] --> Dims
    Gen["Python event generator (Faker + EORS skew + returns)"] --> Kafka["Kafka (apache/kafka-native KRaft)"]
    Kafka --> Bronze["Spark Structured Streaming -> Delta bronze"]
    Bronze --> Silver["Batch Silver: parse, dedup, watermark, quarantine + broadcast dim_product"]
    Silver --> Dims["SCD2 dims via Delta MERGE"]
    Silver --> Facts["fact_orders MERGE for returns/RTO, fact_clickstream"]
    Dims --> Gold["Gold: GMV vs Net Revenue, return/RTO rates, funnel, top styles"]
    Facts --> Gold
    Gold --> DQ["Data quality checks -> dq_results"]
    Airflow["Airflow DAG hourly"] -.orchestrates.-> Silver
    Airflow -.-> Dims
    Airflow -.-> Facts
    Airflow -.-> Gold
    Airflow -.-> DQ
    Silver -->|"exported Parquet sample"| Databricks["Databricks Free Edition: UC Volume, Job, AI/BI Dashboard"]
```

## Repo layout (this `Myntra-Project/` folder, pushed to GitHub)
- `docker-compose.yml`: `apache/kafka-native` (GraalVM native single-node KRaft, ~250 MB RAM), Spark + Delta (`pyspark` + `delta-spark`, local mode), Airflow (`LocalExecutor` + lightweight Postgres)
- `generator/seed_catalog.py`: bootstrap ~5k–10k SKUs and customers into Delta dims before streaming starts
- `generator/producer.py`: synthetic fashion events to 4 topics:
  - `clickstream` (`page_view`, `size_select`, `wishlist_add`, `add_to_cart`)
  - `orders` (lifecycle: `PLACED` → `SHIPPED` → `DELIVERED` → `RETURN_INITIATED` / `RTO` → `REFUNDED`; ~30% return/RTO rate; delayed event timestamps **capped within the fact MERGE prune window**)
  - `product_updates` (discount, listing price, catalog attribute changes)
  - `customer_updates` (city and loyalty tier changes, e.g. Insider tiers)
  - **EORS skew:** ~65% of traffic weighted to 3 hero brands (`Roadster`, `HRX`, `H&M`) and a small set of high-frequency guest/bot `user_id`s for flash-sale hot keys
- `jobs/bronze_stream.py`: Kafka → Delta bronze (raw JSON + topic/partition/offset), checkpoints, processing-time trigger
- `jobs/silver.py`: schema enforcement, dedup on `event_id`, event-time watermarking for late returns/clicks, bad rows → `silver_quarantine`, **broadcast join** to `dim_product` (`is_current = true`) for `brand`, `article_type`, `category`
- `jobs/dims_scd2.py`: `dim_product` / `dim_customer` SCD Type 2 via Delta `MERGE` (`effective_from`, `effective_to`, `is_current`); `dim_date` SCD1
- `jobs/facts.py`:
  - `fact_orders` partitioned by `order_date`; **partition-pruned Delta `MERGE`** so late `RETURN_INITIATED` / `RTO` / `REFUNDED` events update status and `net_revenue` without full-table scans (prune window must match generator return lag)
  - `fact_clickstream` for enriched browse / size-select events
- `jobs/gold.py`:
  - `gold_daily_brand_revenue`: **GMV vs Net Revenue**, Return Rate %, RTO Rate % by brand and category
  - `gold_conversion_funnel`: `view` → `size_select` → `wishlist_add` → `add_to_cart` → `order_placed` → `delivered_net`
  - `gold_top_styles`: top `style_id`s by net realized revenue (penalizing high-return items)
- `jobs/dq_checks.py`: freshness, completeness, nulls, uniqueness, schema, and **financial invariants** (`gmv >= net_revenue`, return rate bounds) → `dq_results`; fail Airflow on critical violations
- `dags/fashion_lakehouse_dag.py`: hourly `silver` → `dims` → `facts` → `gold` → `dq` → `optimize`; retries, catchup/backfills via logical date, failure/SLA callbacks
- `tuning/benchmarks.py` + `tuning/RESULTS.md`: reproducible benchmarks with `explain()` plans and timings
- `databricks/`: Free Edition notebooks (SCD2, return MERGE, gold)
- `tests/` + `.github/workflows/ci.yml`
- `README.md`: architecture, setup, results table, demo GIF, live dashboard link

## Running it on 8 GB RAM (zero paid services)
- Allocate ~5 GB to Docker Desktop. Prefer `apache/kafka-native` (~250 MB) over JVM Kafka.
- Spark `spark.driver.memory=2g`. Airflow: `webserver` + `scheduler` only.
- Keep `dim_product` at 5k–10k SKUs (&lt; ~2 MB) so broadcast joins stay in memory.
- Run streaming bronze and the hourly batch DAG **sequentially** during demos.
- Run tuning benchmarks offline on a generated 10–20M row Parquet set (~1–2 GB) with Kafka stopped.

## Spark tuning experiments (resume metrics)
Baseline vs optimized on the skewed 10–20M row dataset; save wall-clock timings and physical plans:

1. **Broadcast vs sort-merge join:** `dim_product` onto `fact_clickstream` / `fact_orders`
2. **EORS skew mitigation:** hero-brand / hot `user_id` joins — baseline vs key salting vs AQE skew join
3. **Shuffle partitions:** default `200` vs tuned + AQE coalesce partitions
4. **Partition pruning on return MERGE:** full-table MERGE/scan vs `order_date` prune window aligned with generator lag
5. **Small files / data skipping:** raw micro-batch files vs `OPTIMIZE ... ZORDER BY (style_id)` + `VACUUM`, measured on brand/style gold queries

## Databricks Free Edition (permanent live demo)
- Export a Silver Parquet sample (multi-stage return/RTO + SCD2 updates) to a **Unity Catalog Volume**
- Run SCD2 MERGE, return/RTO MERGE, and gold notebooks via a **Databricks Job**
- Publish an **AI/BI Dashboard**: GMV vs Net Revenue, brand return/RTO rates, funnel drop-offs
- Keep low-level Spark tuning on the local Docker stack (Free Edition serverless hides many AQE/shuffle knobs)

## Build order (3–4 weeks part-time)
1. Docker stack, seed catalog, EORS/returns generator, Bronze streaming
2. Silver (quarantine + broadcast dim), SCD2, `fact_orders` return MERGE, Gold, pytest
3. DQ (including GMV/Net invariants) + Airflow hourly DAG
4. Five tuning experiments → `tuning/RESULTS.md`
5. Databricks Free Edition port + AI/BI dashboard
6. README, demo GIF, CI, GitHub push

## Finally: update the resume
Uncomment and fill the project block in `Resume/main.tex` with GitHub link, Databricks dashboard link, and measured before/after numbers from `tuning/RESULTS.md`. Add PySpark, Spark SQL, Kafka, Delta Lake, and Databricks under Skills.
