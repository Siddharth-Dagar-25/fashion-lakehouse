"""Build fact_clickstream and upsert fact_orders via partition-pruned Delta MERGE.

Late RETURN_INITIATED / RTO / REFUNDED events update net_revenue in place.
Prune window is aligned with generator MAX_RETURN_LAG_DAYS / MERGE_PRUNE_DAYS.

    python -m jobs.facts
"""

from __future__ import annotations

import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import MERGE_PRUNE_DAYS, delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402


def build_fact_clickstream(spark) -> None:
    clicks = (
        spark.read.format("delta")
        .load(delta_path("silver_clickstream"))
        .select(
            "event_id",
            "event_type",
            "event_ts",
            "event_date",
            "customer_id",
            "session_id",
            "product_id",
            "style_id",
            "brand",
            "article_type",
            "category",
            "device",
            "platform",
        )
    )
    (
        clicks.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("event_date")
        .save(delta_path("fact_clickstream"))
    )


def _latest_order_state(spark):
    """Collapse silver order events to latest status per order_id (within prune window)."""
    orders = spark.read.format("delta").load(delta_path("silver_orders"))
    pruned = orders.filter(
        F.col("order_date") >= F.date_sub(F.current_date(), MERGE_PRUNE_DAYS)
    )
    # Rank lifecycle so REFUNDED / RETURN wins over earlier states when timestamps tie
    status_rank = (
        F.when(F.col("order_status") == "REFUNDED", 6)
        .when(F.col("order_status") == "RETURN_INITIATED", 5)
        .when(F.col("order_status") == "RTO", 5)
        .when(F.col("order_status") == "DELIVERED", 4)
        .when(F.col("order_status") == "SHIPPED", 3)
        .when(F.col("order_status") == "PLACED", 2)
        .otherwise(1)
    )
    w = Window.partitionBy("order_id").orderBy(F.col("event_ts").desc(), status_rank.desc())
    latest = (
        pruned.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "order_id",
            "order_date",
            "customer_id",
            "product_id",
            "style_id",
            "brand",
            "qty",
            "gmv",
            "net_revenue",
            "order_status",
            "payment_method",
            F.col("event_ts").alias("last_event_ts"),
        )
        .withColumn(
            "is_returned",
            F.col("order_status").isin("RETURN_INITIATED", "REFUNDED"),
        )
        .withColumn("is_rto", F.col("order_status") == "RTO")
    )
    return latest


def upsert_fact_orders(spark) -> None:
    staging = _latest_order_state(spark)
    path = delta_path("fact_orders")

    try:
        DeltaTable.forPath(spark, path)
        exists = True
    except Exception:  # noqa: BLE001
        exists = False

    if not exists:
        (
            staging.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("order_date")
            .save(path)
        )
        print(f"Created fact_orders with {staging.count()} rows")
        return

    target = DeltaTable.forPath(spark, path)
    # Partition-pruned MERGE: only touch recent order_date partitions
    merge_cond = f"""
        t.order_id = s.order_id
        AND t.order_date >= date_sub(current_date(), {MERGE_PRUNE_DAYS})
    """
    (
        target.alias("t")
        .merge(staging.alias("s"), merge_cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"Merged into fact_orders (prune_days={MERGE_PRUNE_DAYS})")


def main() -> None:
    spark = build_spark("facts")
    build_fact_clickstream(spark)
    upsert_fact_orders(spark)
    for t in ("fact_clickstream", "fact_orders"):
        print(f"{t}: {spark.read.format('delta').load(delta_path(t)).count()} rows")


if __name__ == "__main__":
    main()
