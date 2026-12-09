# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — SCD Type 2 dimensions
# MAGIC Reads product/customer updates from a UC Volume silver sample and MERGEs into `fashion.dim_product` / `fashion.dim_customer`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

dbutils.widgets.text("volume_root", "/Volumes/workspace/default/fashion_lakehouse")
dbutils.widgets.text("catalog_schema", "workspace.fashion")
VOLUME = dbutils.widgets.get("volume_root").rstrip("/")
SCHEMA = dbutils.widgets.get("catalog_schema")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
MERGE_PRUNE_DAYS = 60

# COMMAND ----------

def latest(df, key, ts="event_ts"):
    if ts not in df.columns:
        return df.dropDuplicates([key])
    w = Window.partitionBy(key).orderBy(F.col(ts).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

prod_updates = spark.read.parquet(f"{VOLUME}/silver_sample/silver_product_updates")
cust_updates = spark.read.parquet(f"{VOLUME}/silver_sample/silver_customer_updates")
seed_prod = spark.read.parquet(f"{VOLUME}/silver_sample/dim_product")
seed_cust = spark.read.parquet(f"{VOLUME}/silver_sample/dim_customer")

# COMMAND ----------

# Bootstrap current dims once
if not spark.catalog.tableExists(f"{SCHEMA}.dim_product"):
    seed_prod.write.format("delta").mode("overwrite").saveAsTable(f"{SCHEMA}.dim_product")
if not spark.catalog.tableExists(f"{SCHEMA}.dim_customer"):
    seed_cust.write.format("delta").mode("overwrite").saveAsTable(f"{SCHEMA}.dim_customer")

# COMMAND ----------

updates = latest(prod_updates, "product_id").select(
    "product_id",
    "style_id",
    "brand",
    "gender",
    "article_type",
    "category",
    F.col("mrp").cast("double").alias("mrp"),
    F.col("discount_pct").cast("double").alias("discount_pct"),
    F.col("listing_price").cast("double").alias("listing_price"),
    F.col("event_ts").alias("effective_from"),
).withColumn("is_hero_sku", F.col("brand").isin("Roadster", "HRX", "H&M"))

dt = DeltaTable.forName(spark, f"{SCHEMA}.dim_product")
(
    dt.alias("t")
    .merge(updates.alias("s"), "t.product_id = s.product_id AND t.is_current = true")
    .whenMatchedUpdate(
        condition="""
          t.listing_price <> s.listing_price
          OR t.discount_pct <> s.discount_pct
          OR t.brand <> s.brand
          OR t.article_type <> s.article_type
        """,
        set={"is_current": "false", "effective_to": "s.effective_from"},
    )
    .execute()
)

current = spark.table(f"{SCHEMA}.dim_product").filter("is_current = true")
to_insert = (
    updates.alias("s")
    .join(current.alias("c"), "product_id", "left_anti")
    .withColumn("effective_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True))
)
to_insert.write.format("delta").mode("append").saveAsTable(f"{SCHEMA}.dim_product")
print("dim_product current=", spark.table(f"{SCHEMA}.dim_product").filter("is_current").count())

# COMMAND ----------

cust = latest(cust_updates, "customer_id").select(
    "customer_id", "city", "loyalty_tier", F.col("event_ts").alias("effective_from")
).withColumn("is_hot_user", F.lit(False))

dtc = DeltaTable.forName(spark, f"{SCHEMA}.dim_customer")
(
    dtc.alias("t")
    .merge(cust.alias("s"), "t.customer_id = s.customer_id AND t.is_current = true")
    .whenMatchedUpdate(
        condition="t.city <> s.city OR t.loyalty_tier <> s.loyalty_tier",
        set={"is_current": "false", "effective_to": "s.effective_from"},
    )
    .execute()
)
current_c = spark.table(f"{SCHEMA}.dim_customer").filter("is_current = true")
(
    cust.alias("s")
    .join(current_c.alias("c"), "customer_id", "left_anti")
    .withColumn("effective_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True))
    .write.format("delta")
    .mode("append")
    .saveAsTable(f"{SCHEMA}.dim_customer")
)
display(spark.table(f"{SCHEMA}.dim_product").filter("is_current").groupBy("brand").count())
