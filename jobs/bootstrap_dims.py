"""Load seed JSONL into Delta dimension tables (SCD2-ready).

Run once after seed_catalog and before silver enrichment:
    python -m jobs.bootstrap_dims
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import SEED_ROOT, delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402


def load_jsonl(spark, name: str):
    path = str(SEED_ROOT / f"{name}.jsonl")
    return spark.read.json(path)


def main() -> None:
    spark = build_spark("bootstrap-dims")

    products = (
        load_jsonl(spark, "dim_product")
        .withColumn("mrp", F.col("mrp").cast("double"))
        .withColumn("discount_pct", F.col("discount_pct").cast("double"))
        .withColumn("listing_price", F.col("listing_price").cast("double"))
        .withColumn("effective_from", F.to_timestamp("effective_from"))
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
    )
    customers = (
        load_jsonl(spark, "dim_customer")
        .withColumn("effective_from", F.to_timestamp("effective_from"))
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
    )
    dates = load_jsonl(spark, "dim_date")

    (
        products.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path("dim_product"))
    )
    (
        customers.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path("dim_customer"))
    )
    (
        dates.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path("dim_date"))
    )

    print("Bootstrapped Delta dims:")
    for table in ("dim_product", "dim_customer", "dim_date"):
        count = spark.read.format("delta").load(delta_path(table)).count()
        print(f"  {table}: {count} rows -> {delta_path(table)}")


if __name__ == "__main__":
    main()
