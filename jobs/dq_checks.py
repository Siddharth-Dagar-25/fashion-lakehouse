"""Data quality checks including GMV >= Net Revenue financial invariants.

Writes results to dq_results Delta table and exits non-zero on critical failures.
    python -m jobs.dq_checks
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Row
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402


def check(name: str, passed: bool, severity: str, details: str) -> dict:
    return {
        "check_name": name,
        "passed": passed,
        "severity": severity,
        "details": details,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


def main() -> int:
    spark = build_spark("dq-checks")
    results: list[dict] = []

    # Freshness: silver_orders has rows
    try:
        orders = spark.read.format("delta").load(delta_path("fact_orders"))
        order_count = orders.count()
        results.append(
            check("fact_orders_not_empty", order_count > 0, "critical", f"rows={order_count}")
        )
    except Exception as exc:  # noqa: BLE001
        results.append(check("fact_orders_readable", False, "critical", str(exc)))
        order_count = 0
        orders = None

    if orders is not None and order_count > 0:
        null_ids = orders.filter(F.col("order_id").isNull()).count()
        results.append(
            check("fact_orders_order_id_not_null", null_ids == 0, "critical", f"nulls={null_ids}")
        )

        bad_money = orders.filter(F.col("net_revenue") > F.col("gmv")).count()
        results.append(
            check(
                "fact_orders_net_le_gmv",
                bad_money == 0,
                "critical",
                f"violations={bad_money}",
            )
        )

        dupes = (
            orders.groupBy("order_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )
        results.append(
            check("fact_orders_unique_order_id", dupes == 0, "critical", f"dupe_keys={dupes}")
        )

    # Gold financial invariant
    try:
        gold = spark.read.format("delta").load(delta_path("gold_daily_brand_revenue"))
        gold_bad = gold.filter(F.col("net_revenue") > F.col("gmv")).count()
        results.append(
            check(
                "gold_net_le_gmv",
                gold_bad == 0,
                "critical",
                f"violations={gold_bad}",
            )
        )
        # Soft bound: return rate should usually be under 80% on synthetic data
        extreme = gold.filter(F.col("return_rate_pct") > 80).count()
        results.append(
            check(
                "gold_return_rate_sane",
                extreme == 0,
                "warning",
                f"rows_over_80pct={extreme}",
            )
        )
    except Exception as exc:  # noqa: BLE001
        results.append(check("gold_readable", False, "critical", str(exc)))

    # Quarantine volume warning
    try:
        q = spark.read.format("delta").load(delta_path("silver_quarantine")).count()
        results.append(check("quarantine_volume", True, "info", f"rows={q}"))
    except Exception as exc:  # noqa: BLE001
        results.append(check("quarantine_readable", False, "warning", str(exc)))

    result_df = spark.createDataFrame([Row(**r) for r in results])
    (
        result_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(delta_path("dq_results"))
    )

    print("DQ results:")
    for r in results:
        flag = "PASS" if r["passed"] else "FAIL"
        print(f"  [{flag}] {r['severity']}: {r['check_name']} — {r['details']}")

    critical_fail = any(not r["passed"] and r["severity"] == "critical" for r in results)
    return 1 if critical_fail else 0


if __name__ == "__main__":
    raise SystemExit(main())
