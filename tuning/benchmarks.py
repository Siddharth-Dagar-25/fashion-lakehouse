"""Spark tuning harness for fashion lakehouse (EORS skew).

Runs five experiments sized for ~8 GB hosts and writes:
  - timing table → stdout + tuning/RESULTS.md
  - explain plans → tuning/plans/

    python -m tuning.benchmarks
    # or: docker compose --profile spark run --rm spark python3 -m tuning.benchmarks
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import HERO_BRANDS, MERGE_PRUNE_DAYS, delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
PLANS = ROOT / "tuning" / "plans"
RESULTS = ROOT / "tuning" / "RESULTS.md"
TMP = ROOT / "tuning" / "tmp"

# Sized for local[2] + 2g driver; override with BENCH_N_ORDERS / BENCH_N_CLICKS
N_ORDERS = int(os.getenv("BENCH_N_ORDERS", "2_000_000"))
N_CLICKS = int(os.getenv("BENCH_N_CLICKS", "3_000_000"))
N_PRODUCTS = int(os.getenv("BENCH_N_PRODUCTS", "8000"))
SKEW_RATIO = float(os.getenv("BENCH_SKEW_RATIO", "0.65"))
WARMUP = os.getenv("BENCH_WARMUP", "1") == "1"


def timed(label: str, fn):
    if WARMUP:
        try:
            fn()
        except Exception:
            pass
    t0 = time.perf_counter()
    result = fn()
    dt = time.perf_counter() - t0
    print(f"{label}: {dt:.2f}s")
    return result, round(dt, 2)


def save_plan(spark, name: str, df: DataFrame) -> None:
    PLANS.mkdir(parents=True, exist_ok=True)
    plan = df._jdf.queryExecution().simpleString()
    (PLANS / f"{name}.txt").write_text(plan)


def skewed_product_ids(n: int):
    """~SKEW_RATIO of ids map into the first 3% of products (hero brands)."""
    hero_bucket = max(3, int(N_PRODUCTS * 0.03))
    return (
        F.when(F.rand(42) < SKEW_RATIO, (F.rand(7) * hero_bucket).cast("int") % hero_bucket)
        .otherwise((F.rand(11) * N_PRODUCTS).cast("int") % N_PRODUCTS)
        .cast("string")
    )


def build_dims(spark) -> DataFrame:
    return (
        spark.range(0, N_PRODUCTS)
        .withColumnRenamed("id", "pid")
        .withColumn("product_id", F.col("pid").cast("string"))
        .withColumn(
            "brand",
            F.when(F.col("pid") < N_PRODUCTS * 0.01, F.lit(HERO_BRANDS[0]))
            .when(F.col("pid") < N_PRODUCTS * 0.02, F.lit(HERO_BRANDS[1]))
            .when(F.col("pid") < N_PRODUCTS * 0.03, F.lit(HERO_BRANDS[2]))
            .otherwise(F.lit("Other")),
        )
        .withColumn("style_id", F.concat(F.lit("STY"), (F.col("pid") % 500).cast("string")))
        .drop("pid")
    )


def build_orders(spark) -> DataFrame:
    return (
        spark.range(0, N_ORDERS)
        .withColumn("order_id", F.concat(F.lit("O"), F.col("id").cast("string")))
        .withColumn("product_id", skewed_product_ids(N_ORDERS))
        .withColumn("gmv", (F.rand(3) * 40 + 10).cast("double"))
        .withColumn("net_revenue", F.col("gmv") * F.lit(0.85))
        .withColumn(
            "order_date",
            F.date_sub(F.current_date(), (F.rand(5) * MERGE_PRUNE_DAYS).cast("int")),
        )
        .withColumn(
            "order_status",
            F.when(F.rand(9) < 0.7, F.lit("DELIVERED")).otherwise(F.lit("REFUNDED")),
        )
        .drop("id")
    )


def build_clicks(spark) -> DataFrame:
    return (
        spark.range(0, N_CLICKS)
        .withColumn("event_id", F.concat(F.lit("E"), F.col("id").cast("string")))
        .withColumn("product_id", skewed_product_ids(N_CLICKS))
        .withColumn("style_id", F.concat(F.lit("STY"), (F.col("product_id").cast("int") % 500).cast("string")))
        .drop("id")
    )


def exp_broadcast_vs_smj(spark, orders: DataFrame, dims: DataFrame) -> dict:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

    def smj():
        df = orders.join(dims, "product_id").groupBy("brand").agg(F.sum("gmv").alias("gmv"))
        save_plan(spark, "01_sort_merge_join", df)
        return df.collect()

    _, smj_s = timed("01_sort_merge_join", smj)

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)

    def bcast():
        df = orders.join(F.broadcast(dims), "product_id").groupBy("brand").agg(F.sum("gmv").alias("gmv"))
        save_plan(spark, "01_broadcast_join", df)
        return df.collect()

    _, bcast_s = timed("01_broadcast_join", bcast)
    speedup = round(smj_s / bcast_s, 2) if bcast_s > 0 else None
    return {
        "name": "Broadcast vs sort-merge join",
        "baseline": f"{smj_s}s",
        "optimized": f"{bcast_s}s",
        "speedup": f"{speedup}x" if speedup else "n/a",
        "notes": f"n_orders={N_ORDERS:,}; dim broadcast; plans in tuning/plans/",
    }


def exp_skew_salt_vs_aqe(spark, orders: DataFrame, dims: DataFrame) -> dict:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "64")

    def salted():
        salt_n = 16
        left = orders.withColumn("salt", (F.rand(1) * salt_n).cast("int"))
        right = (
            dims.withColumn("salt", F.explode(F.array(*[F.lit(i) for i in range(salt_n)])))
        )
        df = (
            left.join(right, ["product_id", "salt"])
            .groupBy("brand")
            .agg(F.sum("gmv").alias("gmv"))
        )
        save_plan(spark, "02_salted_join", df)
        return df.collect()

    _, salt_s = timed("02_salted_join", salted)

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3")
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", str(16 * 1024 * 1024))

    def aqe():
        df = orders.join(dims, "product_id").groupBy("brand").agg(F.sum("gmv").alias("gmv"))
        save_plan(spark, "02_aqe_skew_join", df)
        return df.collect()

    _, aqe_s = timed("02_aqe_skew_join", aqe)
    # Report the better of the two as optimized vs salted baseline convention:
    # baseline = salted (classic), optimized = AQE skew join
    speedup = round(salt_s / aqe_s, 2) if aqe_s > 0 else None
    return {
        "name": "EORS skew: salting vs AQE skew join",
        "baseline": f"{salt_s}s (salt)",
        "optimized": f"{aqe_s}s (AQE)",
        "speedup": f"{speedup}x" if speedup else "n/a",
        "notes": f"~{int(SKEW_RATIO*100)}% traffic on hero brands {', '.join(HERO_BRANDS)}",
    }


def exp_shuffle_partitions(spark, orders: DataFrame, dims: DataFrame) -> dict:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "200")

    def wide():
        df = orders.join(dims, "product_id").groupBy("brand", "style_id").agg(F.sum("gmv").alias("gmv"))
        save_plan(spark, "03_shuffle_200", df)
        return df.collect()

    _, wide_s = timed("03_shuffle_partitions_200", wide)

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "64")

    def tuned():
        df = orders.join(dims, "product_id").groupBy("brand", "style_id").agg(F.sum("gmv").alias("gmv"))
        save_plan(spark, "03_shuffle_aqe", df)
        return df.collect()

    _, tuned_s = timed("03_shuffle_aqe_coalesce", tuned)
    speedup = round(wide_s / tuned_s, 2) if tuned_s > 0 else None
    return {
        "name": "Shuffle partitions 200 vs tuned + AQE coalesce",
        "baseline": f"{wide_s}s (200)",
        "optimized": f"{tuned_s}s (64+AQE)",
        "speedup": f"{speedup}x" if speedup else "n/a",
        "notes": "local[2] / 2g driver; AQE coalescePartitions on",
    }


def exp_merge_prune(spark, orders: DataFrame) -> dict:
    TMP.mkdir(parents=True, exist_ok=True)
    full_path = str(TMP / "fact_orders_full")
    prune_path = str(TMP / "fact_orders_prune")

    # Seed a partitioned fact table
    seed = (
        orders.withColumn("net_revenue", F.col("gmv") * 0.9)
        .select("order_id", "order_date", "product_id", "gmv", "net_revenue", "order_status")
    )
    (
        seed.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("order_date")
        .save(full_path)
    )
    (
        seed.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("order_date")
        .save(prune_path)
    )

    # Synthetic late returns (~5% of rows) within prune window
    returns = (
        seed.filter(F.col("order_date") >= F.date_sub(F.current_date(), MERGE_PRUNE_DAYS))
        .sample(False, 0.05, seed=21)
        .withColumn("order_status", F.lit("REFUNDED"))
        .withColumn("net_revenue", F.lit(0.0))
    )
    returns.cache()
    returns.count()

    from delta.tables import DeltaTable

    def full_scan_merge():
        tgt = DeltaTable.forPath(spark, full_path)
        (
            tgt.alias("t")
            .merge(returns.alias("s"), "t.order_id = s.order_id")
            .whenMatchedUpdate(
                set={
                    "order_status": "s.order_status",
                    "net_revenue": "s.net_revenue",
                }
            )
            .execute()
        )

    _, full_s = timed("04_merge_full_scan", full_scan_merge)

    def pruned_merge():
        tgt = DeltaTable.forPath(spark, prune_path)
        # Partition prune predicate on target side via merge condition
        (
            tgt.alias("t")
            .merge(
                returns.alias("s"),
                "t.order_id = s.order_id AND t.order_date >= date_sub(current_date(), "
                + str(MERGE_PRUNE_DAYS)
                + ")",
            )
            .whenMatchedUpdate(
                set={
                    "order_status": "s.order_status",
                    "net_revenue": "s.net_revenue",
                }
            )
            .execute()
        )

    _, prune_s = timed("04_merge_partition_prune", pruned_merge)
    speedup = round(full_s / prune_s, 2) if prune_s > 0 else None
    returns.unpersist()
    return {
        "name": "Return MERGE full scan vs partition prune",
        "baseline": f"{full_s}s",
        "optimized": f"{prune_s}s",
        "speedup": f"{speedup}x" if speedup else "n/a",
        "notes": f"MERGE_PRUNE_DAYS={MERGE_PRUNE_DAYS}; late refunds ~5% of orders",
    }


def exp_optimize_zorder(spark, clicks: DataFrame) -> dict:
    TMP.mkdir(parents=True, exist_ok=True)
    path = str(TMP / "fact_clicks_small_files")

    # Force many small files via repartition
    (
        clicks.repartition(64)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )

    def query_before():
        df = (
            spark.read.format("delta")
            .load(path)
            .groupBy("style_id")
            .count()
            .orderBy(F.desc("count"))
            .limit(20)
        )
        save_plan(spark, "05_query_before_optimize", df)
        return df.collect()

    _, before_s = timed("05_gold_query_before_optimize", query_before)

    spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY (style_id)")

    def query_after():
        df = (
            spark.read.format("delta")
            .load(path)
            .groupBy("style_id")
            .count()
            .orderBy(F.desc("count"))
            .limit(20)
        )
        save_plan(spark, "05_query_after_optimize", df)
        return df.collect()

    _, after_s = timed("05_gold_query_after_zorder", query_after)
    speedup = round(before_s / after_s, 2) if after_s > 0 else None
    return {
        "name": "Small files vs OPTIMIZE ZORDER(style_id) + VACUUM",
        "baseline": f"{before_s}s",
        "optimized": f"{after_s}s",
        "speedup": f"{speedup}x" if speedup else "n/a",
        "notes": "64 small files → ZORDER(style_id); top-style style aggregate",
    }


def write_results(rows: list[dict], meta: dict) -> None:
    lines = [
        "# Spark Tuning Results",
        "",
        f"Generated by `python -m tuning.benchmarks` on a skewed EORS-style dataset.",
        "",
        f"- Orders: **{meta['n_orders']:,}** | Clicks: **{meta['n_clicks']:,}** | Products: **{meta['n_products']:,}**",
        f"- Skew: **{int(meta['skew']*100)}%** traffic on hero brands {', '.join(HERO_BRANDS)}",
        f"- Spark: `{meta['spark_master']}`, driver memory `{meta['driver_memory']}`",
        f"- Host note: {meta.get('host_note', 'local Docker / host Spark')}",
        "",
        "| Experiment | Baseline | Optimized | Speedup | Notes |",
        "|---|---|---|---|---|",
    ]
    for r in rows:
        lines.append(
            f"| {r['name']} | {r['baseline']} | {r['optimized']} | {r['speedup']} | {r['notes']} |"
        )
    lines += [
        "",
        "## How to reproduce",
        "```bash",
        "docker compose --profile spark run --rm \\",
        "  -e BENCH_N_ORDERS=2000000 -e BENCH_N_CLICKS=3000000 \\",
        "  spark python3 -m tuning.benchmarks",
        "```",
        "",
        "Explain plans are under `tuning/plans/`.",
        "",
    ]
    RESULTS.write_text("\n".join(lines) + "\n")
    (ROOT / "tuning" / "last_run.json").write_text(json.dumps({"meta": meta, "rows": rows}, indent=2))
    print(f"Wrote {RESULTS}")


def main() -> None:
    # Prefer existing lakehouse delta root if present (for MERGE/OPTIMIZE realism)
    os.environ.setdefault("SPARK_DRIVER_MEMORY", "2g")
    os.environ.setdefault("SPARK_MASTER", "local[2]")
    os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "8")
    os.environ.setdefault(
        "SPARK_WAREHOUSE",
        str(ROOT / "spark-warehouse"),
    )
    # Host paths (not Docker) when running outside compose
    if not Path("/opt/lakehouse").exists():
        os.environ.setdefault("DELTA_ROOT", str(ROOT / "data" / "delta"))

    spark = build_spark("fashion-tuning")
    print(f"Building skewed dataset: orders={N_ORDERS:,} clicks={N_CLICKS:,} …")
    dims = build_dims(spark).cache()
    orders = build_orders(spark).cache()
    clicks = build_clicks(spark).cache()
    print(f"dims={dims.count():,} orders={orders.count():,} clicks={clicks.count():,}")

    rows = [
        exp_broadcast_vs_smj(spark, orders, dims),
        exp_skew_salt_vs_aqe(spark, orders, dims),
        exp_shuffle_partitions(spark, orders, dims),
        exp_merge_prune(spark, orders),
        exp_optimize_zorder(spark, clicks),
    ]

    meta = {
        "n_orders": N_ORDERS,
        "n_clicks": N_CLICKS,
        "n_products": N_PRODUCTS,
        "skew": SKEW_RATIO,
        "spark_master": spark.conf.get("spark.master"),
        "driver_memory": spark.conf.get("spark.driver.memory"),
        "host_note": "local Spark session (Docker or host)",
    }
    write_results(rows, meta)
    spark.stop()


if __name__ == "__main__":
    main()
