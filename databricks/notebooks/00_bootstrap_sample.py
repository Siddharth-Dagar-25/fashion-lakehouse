# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Bootstrap sample data into UC tables (no local upload needed)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SCHEMA = "workspace.fashion"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

# COMMAND ----------

# Synthetic fashion silver + dims sized for Free Edition
n_prod, n_cust, n_orders, n_clicks = 2000, 5000, 50000, 80000
hero = ["Roadster", "HRX", "H&M"]

dims = (
    spark.range(0, n_prod)
    .withColumn("product_id", F.col("id").cast("string"))
    .withColumn(
        "brand",
        F.when(F.col("id") < 60, F.lit(hero[0]))
         .when(F.col("id") < 120, F.lit(hero[1]))
         .when(F.col("id") < 180, F.lit(hero[2]))
         .otherwise(F.lit("Other")),
    )
    .withColumn("style_id", F.concat(F.lit("STY"), (F.col("id") % 200).cast("string")))
    .withColumn("gender", F.when(F.col("id") % 2 == 0, F.lit("Men")).otherwise(F.lit("Women")))
    .withColumn("article_type", F.lit("Tshirts"))
    .withColumn("category", F.lit("Apparel"))
    .withColumn("mrp", (F.rand(1) * 40 + 20).cast("double"))
    .withColumn("discount_pct", (F.rand(2) * 30).cast("double"))
    .withColumn("listing_price", F.col("mrp") * (1 - F.col("discount_pct") / 100))
    .withColumn("is_hero_sku", F.col("brand").isin(*hero))
    .withColumn("effective_from", F.current_timestamp())
    .withColumn("effective_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True))
    .drop("id")
)
dims.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{SCHEMA}.dim_product")

cust = (
    spark.range(0, n_cust)
    .withColumn("customer_id", F.col("id").cast("string"))
    .withColumn("city", F.lit("Delhi"))
    .withColumn("loyalty_tier", F.when(F.col("id") % 5 == 0, F.lit("INSIDER")).otherwise(F.lit("NONE")))
    .withColumn("is_hot_user", F.lit(False))
    .withColumn("effective_from", F.current_timestamp())
    .withColumn("effective_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True))
    .drop("id")
)
cust.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{SCHEMA}.dim_customer")

# COMMAND ----------

prod_u = (
    dims.select("product_id","style_id","brand","gender","article_type","category","mrp","discount_pct","listing_price")
    .withColumn("event_ts", F.current_timestamp())
)
prod_u.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{SCHEMA}.silver_product_updates")

cust_u = (
    cust.select("customer_id","city","loyalty_tier")
    .withColumn("event_ts", F.current_timestamp())
)
cust_u.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(f"{SCHEMA}.silver_customer_updates")

# COMMAND ----------

# Skewed orders with return/RTO lifecycle fields
orders = (
    spark.range(0, n_orders)
    .withColumn("order_id", F.concat(F.lit("O"), F.col("id").cast("string")))
    .withColumn(
        "product_id",
        F.when(F.rand(7) < 0.65, (F.rand(8) * 180).cast("int"))
         .otherwise((F.rand(9) * n_prod).cast("int"))
         .cast("string"),
    )
    .withColumn("customer_id", (F.rand(10) * n_cust).cast("int").cast("string"))
    .withColumn("style_id", F.concat(F.lit("STY"), (F.col("product_id").cast("int") % 200).cast("string")))
    .withColumn(
        "brand",
        F.when(F.col("product_id").cast("int") < 60, F.lit(hero[0]))
         .when(F.col("product_id").cast("int") < 120, F.lit(hero[1]))
         .when(F.col("product_id").cast("int") < 180, F.lit(hero[2]))
         .otherwise(F.lit("Other")),
    )
    .withColumn("qty", F.lit(1))
    .withColumn("gmv", (F.rand(3) * 40 + 10).cast("double"))
    .withColumn(
        "order_status",
        F.when(F.rand(4) < 0.15, F.lit("REFUNDED"))
         .when(F.rand(5) < 0.08, F.lit("RTO"))
         .when(F.rand(6) < 0.1, F.lit("RETURN_INITIATED"))
         .otherwise(F.lit("DELIVERED")),
    )
    .withColumn(
        "net_revenue",
        F.when(F.col("order_status").isin("REFUNDED","RTO","RETURN_INITIATED"), F.lit(0.0)).otherwise(F.col("gmv") * 0.9),
    )
    .withColumn("payment_method", F.lit("UPI"))
    .withColumn("order_date", F.date_sub(F.current_date(), (F.rand(11) * 45).cast("int")))
    .withColumn("event_ts", F.current_timestamp())
    .withColumn("is_returned", F.col("order_status").isin("RETURN_INITIATED","REFUNDED"))
    .withColumn("is_rto", F.col("order_status") == "RTO")
    .drop("id")
)
orders.write.format("delta").mode("overwrite").option("overwriteSchema","true").partitionBy("order_date").saveAsTable(f"{SCHEMA}.silver_orders")
orders.write.format("delta").mode("overwrite").option("overwriteSchema","true").partitionBy("order_date").saveAsTable(f"{SCHEMA}.fact_orders")

clicks = (
    spark.range(0, n_clicks)
    .withColumn("event_id", F.concat(F.lit("E"), F.col("id").cast("string")))
    .withColumn(
        "event_type",
        F.when(F.rand(1) < 0.6, F.lit("page_view"))
         .when(F.rand(2) < 0.5, F.lit("add_to_cart"))
         .when(F.rand(3) < 0.5, F.lit("wishlist_add"))
         .otherwise(F.lit("size_select")),
    )
    .withColumn("product_id", (F.rand(4) * n_prod).cast("int").cast("string"))
    .withColumn("style_id", F.concat(F.lit("STY"), (F.col("product_id").cast("int") % 200).cast("string")))
    .withColumn(
        "brand",
        F.when(F.col("product_id").cast("int") < 60, F.lit(hero[0]))
         .when(F.col("product_id").cast("int") < 120, F.lit(hero[1]))
         .when(F.col("product_id").cast("int") < 180, F.lit(hero[2]))
         .otherwise(F.lit("Other")),
    )
    .withColumn("customer_id", (F.rand(5) * n_cust).cast("int").cast("string"))
    .withColumn("session_id", F.concat(F.lit("S"), (F.col("id") % 10000).cast("string")))
    .withColumn("device", F.lit("mobile"))
    .withColumn("platform", F.lit("android"))
    .withColumn("event_ts", F.current_timestamp())
    .withColumn("event_date", F.current_date())
    .drop("id")
)
clicks.write.format("delta").mode("overwrite").option("overwriteSchema","true").partitionBy("event_date").saveAsTable(f"{SCHEMA}.silver_clickstream")
clicks.write.format("delta").mode("overwrite").option("overwriteSchema","true").partitionBy("event_date").saveAsTable(f"{SCHEMA}.fact_clickstream")

print("bootstrap complete")
for t in ["dim_product","dim_customer","fact_orders","fact_clickstream"]:
    print(t, spark.table(f"{SCHEMA}.{t}").count())
