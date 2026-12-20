"""
### ecom_maintenance (weekly housekeeping)

* **retention_cleanup** - BashOperator running the package CLI to delete landing and
  staging partitions older than N days. The cutoff is computed from the run's
  *logical* date (`data_interval_end`), never from "now", so reruns are deterministic.
* **warehouse_exists** - `ShortCircuitOperator`: skip everything downstream when
  there is no warehouse yet (the other branching primitive besides `@task.branch`).
* **checkpoint_warehouse** - DuckDB `CHECKPOINT`, inside the single-writer pool.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import dag
from airflow.timetables.interval import CronDataIntervalTimetable

from ecom_airflow.defaults import DEFAULT_ARGS, SETTINGS, WAREHOUSE_POOL


def _checkpoint() -> None:
    import duckdb

    con = duckdb.connect(str(SETTINGS.warehouse_path))
    try:
        con.execute("CHECKPOINT")
    finally:
        con.close()


@dag(
    dag_id="ecom_maintenance",
    description="Weekly retention cleanup and warehouse checkpoint",
    schedule=CronDataIntervalTimetable("@weekly", timezone="UTC"),  # keep data intervals
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["ecommerce", "maintenance"],
    doc_md=__doc__,
)
def ecom_maintenance():
    retention = BashOperator(
        task_id="retention_cleanup",
        bash_command=(
            "python -m ecom_pipeline.cli retention "
            "--as-of {{ data_interval_end | ds }} "
            "--days {{ var.json.get('ecom_config', {}).get('retention_days', 30) }}"
        ),
        env={"ECOM_DATA_DIR": str(SETTINGS.data_dir)},
        append_env=True,  # keep PYTHONPATH etc. from the worker environment
        execution_timeout=timedelta(minutes=15),
    )
    exists = ShortCircuitOperator(
        task_id="warehouse_exists",
        python_callable=lambda: Path(SETTINGS.warehouse_path).exists(),
    )
    checkpoint = PythonOperator(
        task_id="checkpoint_warehouse",
        python_callable=_checkpoint,
        pool=WAREHOUSE_POOL,
    )
    retention >> exists >> checkpoint


ecom_maintenance()
