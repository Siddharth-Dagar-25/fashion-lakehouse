"""Bronze -> Silver batch: parse JSON, dedupe, quarantine, broadcast dim enrichment.

Designed to run hourly via Airflow (or manually):
    python -m jobs.silver
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import BRONZE_TABLES, delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402

CLICK_SCHEMA = """
    event_id STRING,
    event_type STRING,
    event_time STRING,
    customer_id STRING,
    session_id STRING,
    product_id STRING,
    style_id STRING,
    brand STRING,
    article_type STRING,
    category STRING,
    device STRING,
    platform STRING
"""

ORDER_SCHEMA = """
    event_id STRING,
    event_type STRING,
    order_status STRING,
    event_time STRING,
    order_id STRING,
    order_date STRING,
    customer_id STRING,
    product_id STRING,
    style_id STRING,
    brand STRING,
    qty INT,
    gmv DOUBLE,
    net_revenue DOUBLE,
    payment_method STRING
"""

PRODUCT_UPDATE_SCHEMA = """
    event_id STRING,
    event_type STRING,
    event_time STRING,
    product_id STRING,
    style_id STRING,
    brand STRING,
    gender STRING,
    article_type STRING,
    category STRING,
    mrp DOUBLE,
    discount_pct DOUBLE,
    listing_price DOUBLE
"""

CUSTOMER_UPDATE_SCHEMA = """
    event_id STRING,
    event_type STRING,
    event_time STRING,
    customer_id STRING,
    city STRING,
    loyalty_tier STRING
"""


def read_bronze(spark, table: str) -> DataFrame:
    return spark.read.format("delta").load(delta_path(table))


def parse_payload(df: DataFrame, schema: str) -> DataFrame:
    parsed = df.withColumn("parsed", F.from_json("payload_json", schema))
    return parsed.select("kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "ingested_at", "parsed.*")


def dedupe_by_event_id(df: DataFrame) -> DataFrame:
    if "event_id" not in df.columns:
        return df
    w = Window.partitionBy("event_id").orderBy(F.col("kafka_offset").desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def split_good_bad_clicks(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    required_ok = (
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("event_type").isin("page_view", "size_select", "wishlist_add", "add_to_cart")
    )
    good = df.filter(required_ok)
    bad = df.filter(~required_ok).withColumn("quarantine_reason", F.lit("click_schema_or_nulls"))
    return good, bad


def split_good_bad_orders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    required_ok = (
        F.col("event_id").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("order_status").isNotNull()
        & F.col("gmv").isNotNull()
    )
    good = df.filter(required_ok)
    bad = df.filter(~required_ok).withColumn("quarantine_reason", F.lit("order_schema_or_nulls"))
    return good, bad


def enrich_with_dim_product(events: DataFrame, dim_product: DataFrame) -> DataFrame:
    """Broadcast join current product attributes onto events (stream-static style)."""
    current = dim_product.filter(F.col("is_current") == True).select(  # noqa: E712
        F.col("product_id").alias("dim_product_id"),
        F.col("brand").alias("dim_brand"),
        F.col("article_type").alias("dim_article_type"),
        F.col("category").alias("dim_category"),
        F.col("style_id").alias("dim_style_id"),
        F.col("listing_price").alias("dim_listing_price"),
    )
    current_b = F.broadcast(current)
    joined = events.join(
        current_b,
        events.product_id == current_b.dim_product_id,
        "left",
    )
    # Orders don't carry article_type/category — take them from the dim when missing
    for src, dim_col in (
        ("brand", "dim_brand"),
        ("article_type", "dim_article_type"),
        ("category", "dim_category"),
        ("style_id", "dim_style_id"),
    ):
        if src in joined.columns:
            joined = joined.withColumn(src, F.coalesce(F.col(dim_col), F.col(src)))
        else:
            joined = joined.withColumn(src, F.col(dim_col))
    return joined.drop(
        "dim_product_id",
        "dim_brand",
        "dim_article_type",
        "dim_category",
        "dim_style_id",
        "dim_listing_price",
    )


def write_delta(df: DataFrame, table: str, mode: str = "overwrite") -> None:
    (
        df.write.format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
        .save(delta_path(table))
    )


def main() -> None:
    spark = build_spark("silver-batch")

    dim_product = spark.read.format("delta").load(delta_path("dim_product"))

    # --- Clickstream ---
    clicks_raw = parse_payload(read_bronze(spark, BRONZE_TABLES["clickstream"]), CLICK_SCHEMA)
    clicks = dedupe_by_event_id(clicks_raw).withColumn(
        "event_ts", F.to_timestamp("event_time")
    )
    clicks_good, clicks_bad = split_good_bad_clicks(clicks)
    clicks_enriched = enrich_with_dim_product(clicks_good, dim_product).withColumn(
        "event_date", F.to_date("event_ts")
    )
    write_delta(clicks_enriched, "silver_clickstream")

    # --- Orders ---
    orders_raw = parse_payload(read_bronze(spark, BRONZE_TABLES["orders"]), ORDER_SCHEMA)
    orders = dedupe_by_event_id(orders_raw).withColumn("event_ts", F.to_timestamp("event_time"))
    orders_good, orders_bad = split_good_bad_orders(orders)
    orders_enriched = enrich_with_dim_product(orders_good, dim_product)
    write_delta(orders_enriched, "silver_orders")

    # --- Product / customer updates (for SCD2) ---
    prod_upd = dedupe_by_event_id(
        parse_payload(read_bronze(spark, BRONZE_TABLES["product_updates"]), PRODUCT_UPDATE_SCHEMA)
    ).withColumn("event_ts", F.to_timestamp("event_time"))
    cust_upd = dedupe_by_event_id(
        parse_payload(read_bronze(spark, BRONZE_TABLES["customer_updates"]), CUSTOMER_UPDATE_SCHEMA)
    ).withColumn("event_ts", F.to_timestamp("event_time"))
    write_delta(prod_upd, "silver_product_updates")
    write_delta(cust_upd, "silver_customer_updates")

    quarantine = clicks_bad.unionByName(orders_bad, allowMissingColumns=True)
    write_delta(quarantine, "silver_quarantine")

    print("Silver tables written:")
    for t in (
        "silver_clickstream",
        "silver_orders",
        "silver_product_updates",
        "silver_customer_updates",
        "silver_quarantine",
    ):
        print(f"  {t}: {spark.read.format('delta').load(delta_path(t)).count()} rows")


if __name__ == "__main__":
    main()
