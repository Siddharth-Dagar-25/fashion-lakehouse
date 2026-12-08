"""Kafka -> Delta bronze Structured Streaming.

Reads all four fashion topics and writes raw JSON + Kafka metadata into
separate bronze Delta tables with checkpoints.

Usage (inside Spark container or host with Java + packages):
    python -m jobs.bronze_stream
    python -m jobs.bronze_stream --duration 180
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import (  # noqa: E402
    BRONZE_TABLES,
    CHECKPOINT_ROOT,
    DELTA_ROOT,
    KAFKA_BOOTSTRAP,
    TOPICS,
    checkpoint_path,
    delta_path,
)
from jobs.spark_session import build_spark  # noqa: E402


def read_kafka_topic(spark, topic: str, bootstrap: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def to_bronze(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("payload_json"),
        F.current_timestamp().alias("ingested_at"),
    )


def start_query(df: DataFrame, table: str, checkpoint: str, once: bool):
    path = delta_path(table)
    writer = (
        df.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .option("path", path)
        .outputMode("append")
        .queryName(f"bronze_{table}")
    )
    # availableNow drains Kafka once and exits cleanly — better for 8 GB demos
    if once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    return writer.start()


def main(duration: int | None, bootstrap: str, once: bool) -> None:
    DELTA_ROOT.mkdir(parents=True, exist_ok=True)
    CHECKPOINT_ROOT.mkdir(parents=True, exist_ok=True)

    spark = build_spark("bronze-stream")
    queries = []

    for logical_name, topic in TOPICS.items():
        table = BRONZE_TABLES[logical_name]
        raw = read_kafka_topic(spark, topic, bootstrap)
        bronze = to_bronze(raw)
        q = start_query(bronze, table, checkpoint_path(f"bronze_{logical_name}"), once=once)
        queries.append(q)
        print(f"Started bronze stream: topic={topic} -> {delta_path(table)} once={once}")

    if once:
        print("Draining Kafka with availableNow trigger ...")
        for q in queries:
            q.awaitTermination()
        print("Bronze availableNow complete.")
        return

    if duration and duration > 0:
        print(f"Running bronze streams for {duration}s ...")
        spark.streams.awaitAnyTermination(duration)
        for q in queries:
            if q.isActive:
                q.stop()
        print("Stopped after duration.")
    else:
        print("Running until cancelled (Ctrl+C) ...")
        spark.streams.awaitAnyTermination()


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Kafka to Delta bronze streaming")
    p.add_argument(
        "--duration",
        type=int,
        default=0,
        help="Seconds to run (0 = forever; ignored with --once)",
    )
    p.add_argument(
        "--once",
        action="store_true",
        help="Process all pending Kafka messages once (availableNow) and exit",
    )
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    main(args.duration or None, args.bootstrap, once=args.once)
