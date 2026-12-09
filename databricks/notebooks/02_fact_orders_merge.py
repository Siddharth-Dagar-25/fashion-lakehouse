# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — fact_orders partition-pruned MERGE (returns / RTO / refunds)
# MAGIC Collapses silver order lifecycle events and upserts into `fashion.fact_orders`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

dbutils.widgets.text("volume_root", "/Volumes/workspace/default/fashion_lakehouse")
dbutils.widgets.text("catalog_schema", "workspace.fashion")
dbutils.widgets.text("merge_prune_days", "60")
VOLUME = dbutils.widgets.get("volume_root").rstrip("/")
SCHEMA = dbutils.widgets.get("catalog_schema")
MERGE_PRUNE_DAYS = int(dbutils.widgets.get("merge_prune_days"))
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

# COMMAND ----------

orders = spark.read.parquet(f"{VOLUME}/silver_sample/silver_orders")
pruned = orders.filter(F.col("order_date") >= F.date_sub(F.current_date(), MERGE_PRUNE_DAYS))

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
staging = (
    pruned.withColumn("_rn", F.row_number().over(w))
    .filter("_rn = 1")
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
    .withColumn("is_returned", F.col("order_status").isin("RETURN_INITIATED", "REFUNDED"))
    .withColumn("is_rto", F.col("order_status") == "RTO")
)

# COMMAND ----------

table = f"{SCHEMA}.fact_orders"
if not spark.catalog.tableExists(table):
    (
        staging.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("order_date")
        .saveAsTable(table)
    )
    print("created fact_orders", staging.count())
else:
    merge_cond = f"""
      t.order_id = s.order_id
      AND t.order_date >= date_sub(current_date(), {MERGE_PRUNE_DAYS})
    """
    (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(staging.alias("s"), merge_cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"merged fact_orders prune_days={MERGE_PRUNE_DAYS}")

display(
    spark.table(table)
    .groupBy("order_status")
    .agg(F.count("*").alias("n"), F.sum("gmv").alias("gmv"), F.sum("net_revenue").alias("net"))
)
