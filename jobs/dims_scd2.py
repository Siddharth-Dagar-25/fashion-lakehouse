"""SCD Type 2 MERGE for dim_product and dim_customer from silver update streams.

    python -m jobs.dims_scd2
"""

from __future__ import annotations

import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402


def _latest_per_key(df, key: str, ts_col: str = "effective_from"):
    """MERGE requires at most one source row per target key."""
    w = Window.partitionBy(key).orderBy(F.col(ts_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def scd2_merge_products(spark) -> None:
    target = DeltaTable.forPath(spark, delta_path("dim_product"))
    updates = _latest_per_key(
        spark.read.format("delta")
        .load(delta_path("silver_product_updates"))
        .withColumnRenamed("event_ts", "effective_from")
        .select(
            "product_id",
            "style_id",
            "brand",
            "gender",
            "article_type",
            "category",
            F.col("mrp").cast("double").alias("mrp"),
            F.col("discount_pct").cast("double").alias("discount_pct"),
            F.col("listing_price").cast("double").alias("listing_price"),
            "effective_from",
        )
        .withColumn("is_hero_sku", F.col("brand").isin("Roadster", "HRX", "H&M")),
        "product_id",
    )

    # Close current rows that changed
    target.alias("t").merge(
        updates.alias("s"),
        "t.product_id = s.product_id AND t.is_current = true",
    ).whenMatchedUpdate(
        condition="""
            t.listing_price <> s.listing_price
            OR t.discount_pct <> s.discount_pct
            OR t.brand <> s.brand
            OR t.article_type <> s.article_type
        """,
        set={
            "is_current": "false",
            "effective_to": "s.effective_from",
        },
    ).execute()

    # Insert new current versions for changed / new keys
    current = spark.read.format("delta").load(delta_path("dim_product")).filter("is_current = true")
    new_versions = (
        updates.alias("s")
        .join(current.alias("c"), "product_id", "left_anti")
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    # Also insert replacements for keys we just closed
    closed_keys = (
        spark.read.format("delta")
        .load(delta_path("dim_product"))
        .filter("is_current = false AND effective_to IS NOT NULL")
        .select("product_id")
        .distinct()
    )
    replacements = (
        updates.alias("s")
        .join(closed_keys.alias("k"), "product_id", "inner")
        .join(current.alias("c"), "product_id", "left_anti")
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    to_insert = new_versions.unionByName(replacements, allowMissingColumns=True).dropDuplicates(
        ["product_id", "effective_from"]
    )
    to_insert.write.format("delta").mode("append").save(delta_path("dim_product"))


def scd2_merge_customers(spark) -> None:
    target = DeltaTable.forPath(spark, delta_path("dim_customer"))
    updates = _latest_per_key(
        spark.read.format("delta")
        .load(delta_path("silver_customer_updates"))
        .withColumnRenamed("event_ts", "effective_from")
        .select("customer_id", "city", "loyalty_tier", "effective_from")
        .withColumn("is_hot_user", F.lit(False)),
        "customer_id",
    )

    target.alias("t").merge(
        updates.alias("s"),
        "t.customer_id = s.customer_id AND t.is_current = true",
    ).whenMatchedUpdate(
        condition="t.city <> s.city OR t.loyalty_tier <> s.loyalty_tier",
        set={
            "is_current": "false",
            "effective_to": "s.effective_from",
        },
    ).execute()

    current = spark.read.format("delta").load(delta_path("dim_customer")).filter("is_current = true")
    to_insert = (
        updates.alias("s")
        .join(current.alias("c"), "customer_id", "left_anti")
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    to_insert.write.format("delta").mode("append").save(delta_path("dim_customer"))


def main() -> None:
    spark = build_spark("dims-scd2")
    scd2_merge_products(spark)
    scd2_merge_customers(spark)
    for t in ("dim_product", "dim_customer"):
        df = spark.read.format("delta").load(delta_path(t))
        cur = df.filter("is_current = true").count()
        hist = df.filter("is_current = false").count()
        print(f"{t}: current={cur}, historical={hist}")


if __name__ == "__main__":
    main()
