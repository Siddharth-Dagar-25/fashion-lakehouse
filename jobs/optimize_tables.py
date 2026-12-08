"""OPTIMIZE + ZORDER + VACUUM for Delta tables (small-files remediation).

    python -m jobs.optimize_tables
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import delta_path  # noqa: E402
from jobs.spark_session import build_spark  # noqa: E402


TABLES = {
    "fact_clickstream": "style_id",
    "fact_orders": "style_id",
    "silver_clickstream": "product_id",
}


def main() -> None:
    spark = build_spark("optimize-tables")
    for table, zorder_col in TABLES.items():
        path = delta_path(table)
        print(f"OPTIMIZE {table} ZORDER BY ({zorder_col})")
        spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY ({zorder_col})")
        spark.sql(f"VACUUM delta.`{path}` RETAIN 0 HOURS")
    print("Done.")


if __name__ == "__main__":
    main()
