# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold: GMV vs Net Revenue, funnel, top styles
# MAGIC Builds interview-ready gold tables + a simple AI/BI query surface.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("volume_root", "/Volumes/workspace/default/fashion_lakehouse")
dbutils.widgets.text("catalog_schema", "workspace.fashion")
VOLUME = dbutils.widgets.get("volume_root").rstrip("/")
SCHEMA = dbutils.widgets.get("catalog_schema")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

# Prefer UC tables from prior notebooks; fall back to Volume parquet
if spark.catalog.tableExists(f"{SCHEMA}.fact_orders"):
    orders = spark.table(f"{SCHEMA}.fact_orders")
else:
    orders = spark.read.parquet(f"{VOLUME}/silver_sample/silver_orders")

if spark.catalog.tableExists(f"{SCHEMA}.fact_clickstream"):
    clicks = spark.table(f"{SCHEMA}.fact_clickstream")
else:
    try:
        clicks = spark.read.parquet(f"{VOLUME}/silver_sample/silver_clickstream")
    except Exception:
        clicks = None

# COMMAND ----------

if "is_returned" not in orders.columns:
    orders = orders.withColumn(
        "is_returned", F.col("order_status").isin("RETURN_INITIATED", "REFUNDED")
    )
if "is_rto" not in orders.columns:
    orders = orders.withColumn("is_rto", F.col("order_status") == "RTO")

brand_rev = (
    orders.groupBy("order_date", "brand")
    .agg(
        F.sum("gmv").alias("gmv"),
        F.sum("net_revenue").alias("net_revenue"),
        F.countDistinct("order_id").alias("orders"),
        F.sum(F.col("is_returned").cast("int")).alias("returned_orders"),
        F.sum(F.col("is_rto").cast("int")).alias("rto_orders"),
    )
    .withColumn("return_rate_pct", F.round(100 * F.col("returned_orders") / F.col("orders"), 2))
    .withColumn("rto_rate_pct", F.round(100 * F.col("rto_orders") / F.col("orders"), 2))
)
brand_rev.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{SCHEMA}.gold_daily_brand_revenue"
)

# COMMAND ----------

top = (
    orders.groupBy("style_id", "brand", "product_id")
    .agg(
        F.sum("gmv").alias("gmv"),
        F.sum("net_revenue").alias("net_revenue"),
        F.countDistinct("order_id").alias("orders"),
    )
    .orderBy(F.col("net_revenue").desc())
)
top.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{SCHEMA}.gold_top_styles"
)

# COMMAND ----------

if clicks is not None and "event_type" in clicks.columns:
    date_col = "event_date" if "event_date" in clicks.columns else F.to_date("event_ts")
    click_stage = clicks.groupBy(date_col.alias("event_date") if not isinstance(date_col, str) else "event_date", "brand").agg(
        F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"),
    )
    order_stage = orders.groupBy(F.col("order_date").alias("event_date"), "brand").agg(
        F.countDistinct("order_id").alias("orders_placed"),
        F.sum("net_revenue").alias("delivered_net_revenue"),
    )
    funnel = click_stage.join(order_stage, ["event_date", "brand"], "left").fillna(0)
    funnel.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{SCHEMA}.gold_conversion_funnel"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## AI/BI dashboard queries
# MAGIC Point Databricks AI/BI / SQL at these tables:
# MAGIC - `gold_daily_brand_revenue` — GMV vs Net by brand/day
# MAGIC - `gold_top_styles` — hero SKU performance
# MAGIC - `gold_conversion_funnel` — view → cart → order

# COMMAND ----------

display(
    spark.table(f"{SCHEMA}.gold_daily_brand_revenue")
    .groupBy("brand")
    .agg(F.sum("gmv").alias("gmv"), F.sum("net_revenue").alias("net_revenue"))
    .orderBy(F.desc("gmv"))
)
