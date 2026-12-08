"""Placeholder Spark tuning harness — expand in the tuning phase.

Generates a skewed synthetic orders dataset and prints baseline timings for
broadcast join vs sort-merge join as a starter experiment.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from jobs.spark_session import build_spark


def timed(label: str, fn):
    t0 = time.time()
    result = fn()
    dt = time.time() - t0
    print(f"{label}: {dt:.2f}s")
    return result, dt


def main() -> None:
    spark = build_spark("tuning-benchmarks")
    # Small local smoke dataset; replace with 10–20M row Parquet in tuning phase
    facts = (
        spark.range(0, 200_000)
        .withColumn("product_id", (F.col("id") % 1000).cast("string"))
        .withColumn("gmv", (F.col("id") % 50) + F.lit(1.0))
    )
    dims = (
        spark.range(0, 1000)
        .withColumnRenamed("id", "product_id")
        .withColumn("product_id", F.col("product_id").cast("string"))
        .withColumn("brand", F.when(F.col("product_id").cast("int") < 30, F.lit("Roadster")).otherwise(F.lit("Other")))
    )

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

    def smj():
        return facts.join(dims, "product_id").groupBy("brand").sum("gmv").collect()

    timed("sort_merge_join", smj)

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)

    def bcast():
        return facts.join(F.broadcast(dims), "product_id").groupBy("brand").sum("gmv").collect()

    timed("broadcast_join", bcast)
    print("Starter benchmark complete. Expand for full RESULTS.md table.")


if __name__ == "__main__":
    main()
