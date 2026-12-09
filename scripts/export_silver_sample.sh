#!/usr/bin/env bash
# Export a Parquet sample from local Delta silver tables for Databricks UC Volume upload.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${1:-$ROOT/data/export/silver_sample}"
mkdir -p "$OUT"

export DELTA_ROOT="${DELTA_ROOT:-$ROOT/data/delta}"
export SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-2g}"
export SPARK_MASTER="${SPARK_MASTER:-local[2]}"
export SPARK_WAREHOUSE="${SPARK_WAREHOUSE:-$ROOT/spark-warehouse}"

python3 - <<PY
import os, sys
from pathlib import Path
sys.path.insert(0, "${ROOT}")
from jobs.spark_session import build_spark
from config.settings import delta_path

spark = build_spark("export-silver-sample")
out = Path("${OUT}")
out.mkdir(parents=True, exist_ok=True)
tables = [
    "silver_orders",
    "silver_clickstream",
    "silver_product_updates",
    "silver_customer_updates",
    "dim_product",
    "dim_customer",
]
for t in tables:
    src = delta_path(t)
    if not Path(src).exists():
        print(f"skip missing {t}")
        continue
    df = spark.read.format("delta").load(src)
    # Cap size for Free Edition uploads
    n = min(df.count(), 200_000)
    sample = df.limit(n) if n < df.count() else df
    dest = str(out / t)
    sample.write.mode("overwrite").parquet(dest)
    print(f"wrote {t} -> {dest} rows~{n}")
spark.stop()
print("Export complete:", out)
PY

echo "Upload ${OUT} to a Unity Catalog Volume, then run databricks/notebooks/*"
