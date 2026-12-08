"""Gold aggregates: GMV vs Net Revenue, funnel, top styles.

    python -m jobs.gold
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402


def gold_daily_brand_revenue(spark) -> None:
    orders = spark.read.format("delta").load(delta_path("fact_orders"))
    # GMV counted on PLACED/SHIPPED/DELIVERED/return states from original gmv;
    # Net revenue uses current net_revenue (0 after return/RTO/refund).
    agg = (
        orders.groupBy("order_date", "brand")
        .agg(
            F.sum("gmv").alias("gmv"),
            F.sum("net_revenue").alias("net_revenue"),
            F.countDistinct("order_id").alias("orders"),
            F.sum(F.col("is_returned").cast("int")).alias("returned_orders"),
            F.sum(F.col("is_rto").cast("int")).alias("rto_orders"),
        )
        .withColumn(
            "return_rate_pct",
            F.round(100 * F.col("returned_orders") / F.col("orders"), 2),
        )
        .withColumn(
            "rto_rate_pct",
            F.round(100 * F.col("rto_orders") / F.col("orders"), 2),
        )
    )
    (
        agg.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path("gold_daily_brand_revenue"))
    )


def gold_conversion_funnel(spark) -> None:
    clicks = spark.read.format("delta").load(delta_path("fact_clickstream"))
    orders = spark.read.format("delta").load(delta_path("fact_orders"))

    click_stage = (
        clicks.groupBy("event_date", "brand")
        .agg(
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "size_select", 1).otherwise(0)).alias("size_selects"),
            F.sum(F.when(F.col("event_type") == "wishlist_add", 1).otherwise(0)).alias("wishlist_adds"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"),
        )
    )
    order_stage = (
        orders.groupBy(F.col("order_date").alias("event_date"), "brand")
        .agg(
            F.countDistinct("order_id").alias("orders_placed"),
            F.sum(
                F.when(F.col("order_status").isin("DELIVERED", "RETURN_INITIATED", "REFUNDED", "RTO"), 1).otherwise(0)
            ).alias("delivered_like"),
            F.sum("net_revenue").alias("delivered_net_revenue"),
        )
    )
    funnel = click_stage.join(order_stage, ["event_date", "brand"], "left").fillna(0)
    (
        funnel.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path("gold_conversion_funnel"))
    )


def gold_top_styles(spark) -> None:
    orders = spark.read.format("delta").load(delta_path("fact_orders"))
    top = (
        orders.groupBy("style_id", "brand", "product_id")
        .agg(
            F.sum("gmv").alias("gmv"),
            F.sum("net_revenue").alias("net_revenue"),
            F.countDistinct("order_id").alias("orders"),
            F.sum(F.col("is_returned").cast("int")).alias("returned_orders"),
        )
        .withColumn(
            "return_rate_pct",
            F.round(100 * F.col("returned_orders") / F.col("orders"), 2),
        )
        .orderBy(F.col("net_revenue").desc())
    )
    (
        top.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(delta_path("gold_top_styles"))
    )


def main() -> None:
    spark = build_spark("gold")
    gold_daily_brand_revenue(spark)
    gold_conversion_funnel(spark)
    gold_top_styles(spark)
    for t in (
        "gold_daily_brand_revenue",
        "gold_conversion_funnel",
        "gold_top_styles",
    ):
        print(f"{t}: {spark.read.format('delta').load(delta_path(t)).count()} rows")


if __name__ == "__main__":
    main()
