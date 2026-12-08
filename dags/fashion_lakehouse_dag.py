"""Hourly fashion lakehouse DAG: silver -> dims -> facts -> gold -> dq -> optimize.

Note: Spark jobs are invoked via docker compose on the host in local demos.
This DAG uses BashOperator placeholders that call `python -m jobs.*` when the
Airflow workers share the lakehouse mount (compose profile `airflow`).

For the 8 GB local setup, prefer `scripts/run_batch.sh` and treat this DAG as
the orchestration artifact for interviews / Databricks Job parity.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=45),
}

with DAG(
    dag_id="fashion_lakehouse_hourly",
    description="Myntra-style lakehouse: silver -> SCD2 -> facts MERGE -> gold -> DQ -> optimize",
    default_args=DEFAULT_ARGS,
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "delta", "fashion", "myntra-style"],
) as dag:
    # PYTHONPATH so `python -m jobs.*` resolves inside the container mount
    env_prefix = "cd /opt/lakehouse && export PYTHONPATH=/opt/lakehouse &&"

    silver = BashOperator(
        task_id="silver",
        bash_command=f"{env_prefix} python3 -m jobs.silver",
    )
    dims = BashOperator(
        task_id="dims_scd2",
        bash_command=f"{env_prefix} python3 -m jobs.dims_scd2",
    )
    facts = BashOperator(
        task_id="facts",
        bash_command=f"{env_prefix} python3 -m jobs.facts",
    )
    gold = BashOperator(
        task_id="gold",
        bash_command=f"{env_prefix} python3 -m jobs.gold",
    )
    dq = BashOperator(
        task_id="dq_checks",
        bash_command=f"{env_prefix} python3 -m jobs.dq_checks",
    )
    optimize = BashOperator(
        task_id="optimize",
        bash_command=f"{env_prefix} python3 -m jobs.optimize_tables",
    )

    silver >> dims >> facts >> gold >> dq >> optimize
