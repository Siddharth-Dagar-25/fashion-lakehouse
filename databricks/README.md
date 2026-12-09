# Databricks Free Edition port

Ports the local SCD2 / return-MERGE / gold batch jobs onto **Databricks Free Edition** (Unity Catalog, Jobs, AI/BI).

## Prerequisites

1. Create a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace (no credit card).
2. Create a **Unity Catalog Volume**, e.g. `/Volumes/workspace/default/fashion_lakehouse`.
3. Local lakehouse already has silver/dims data under `data/delta/` (from `./scripts/run_batch.sh`).

Keep PATs in a local `.env` — do not commit them.

## Steps

### 1. Export a silver sample from Docker/host

```bash
chmod +x scripts/export_silver_sample.sh
./scripts/export_silver_sample.sh
# → data/export/silver_sample/{silver_*,dim_*}
```

### 2. Upload to a UC Volume

In the Databricks UI (or Databricks CLI):

- Upload `data/export/silver_sample/` into  
  `/Volumes/<catalog>/<schema>/<volume>/silver_sample/`

### 3. Import notebooks

Import from this repo:

| Notebook | Purpose |
|---|---|
| [`notebooks/01_scd2_dims.py`](notebooks/01_scd2_dims.py) | SCD2 MERGE for `dim_product` / `dim_customer` |
| [`notebooks/02_fact_orders_merge.py`](notebooks/02_fact_orders_merge.py) | Partition-pruned `fact_orders` MERGE (returns/RTO) |
| [`notebooks/03_gold_gmv_net.py`](notebooks/03_gold_gmv_net.py) | GMV vs Net, funnel, top styles + AI/BI queries |

Widgets:

- `volume_root` — UC Volume path  
- `catalog_schema` — e.g. `workspace.fashion`  
- `merge_prune_days` — default `60`

### 4. Schedule a Job

Create a **Databricks Job** with tasks in order: `01` → `02` → `03` on a serverless / Free Edition cluster.

### 5. AI/BI dashboard

In AI/BI (or SQL warehouse), chart:

- Daily **GMV vs Net Revenue** by brand (`gold_daily_brand_revenue`)
- Top styles by net revenue (`gold_top_styles`)
- Funnel views → add_to_cart → orders (`gold_conversion_funnel`)

Save a share link for interviews.

## What stays local

Spark AQE / shuffle / broadcast / ZORDER **tuning numbers** are produced by:

```bash
docker compose --profile spark run --rm spark python3 -m tuning.benchmarks
```

See [`../tuning/RESULTS.md`](../tuning/RESULTS.md).
