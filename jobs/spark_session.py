"""Shared SparkSession with Delta Lake extensions."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def build_spark(app_name: str = "fashion-lakehouse") -> SparkSession:
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "2g")
    warehouse = os.getenv("SPARK_WAREHOUSE", "/opt/lakehouse/spark-warehouse")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "false"))
    )

    # Packages are typically provided via SPARK_SUBMIT or image jars; keep optional.
    packages = os.getenv(
        "SPARK_PACKAGES",
        "io.delta:delta-spark_2.12:3.2.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    )
    if packages:
        builder = builder.config("spark.jars.packages", packages)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
