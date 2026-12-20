"""
### ecom_daily_ingest (producer DAG)

Daily ingestion for the fictional retailer **Nimbus Mart**.

For each daily data interval `[data_interval_start, data_interval_end)`:

1. **extract** - wait for the orders and payments exports (`_SUCCESS` markers) with
   reschedule-mode FileSensors, and fetch FX rates from the API (custom operator);
2. **stage_partition** - copy landing CSVs to staging Parquet; return the country list;
3. **transform** - dynamic task mapping: one mapped task per country;
4. **quality_gate** - write-audit-publish: block the load if any error check fails;
5. **load** - idempotent delete+insert of the partition in DuckDB (pool of 1 slot),
   then emit the `FACT_ORDERS` Asset event (with the partition in its `extra`) that
   triggers `ecom_daily_reporting`.

Backfill: `airflow backfill create --dag-id ecom_daily_ingest --from-date 2026-01-01
--to-date 2026-01-14`
(see docs/03-scheduling-logical-dates-backfills.md).
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import TaskGroup, dag, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable

from ecom_airflow.assets import FACT_ORDERS
from ecom_airflow.defaults import (
    API_POOL,
    DEFAULT_ARGS,
    PARTITION_TEMPLATE,
    SETTINGS,
    WAREHOUSE_POOL,
    runtime_config,
)
from ecom_airflow.operators.fx_rates_operator import FxRatesToLandingOperator
from ecom_pipeline.alerting import dag_failure_callback
from ecom_pipeline.partitions import to_partition

# NOTE: no heavy imports (pandas, duckdb) and no I/O at module level. The scheduler's
# DAG processor re-parses this file every ~30 seconds; task code imports what it needs.


def _quality_gate(partition: str, ti, **_context) -> dict:  # noqa: ANN001
    """Classic PythonOperator callable: audit the staged partition before publishing."""
    from ecom_pipeline.quality import run_quality_checks
    from ecom_pipeline.transform import read_partition_facts

    expected = ti.xcom_pull(task_ids="stage_partition", key="countries") or []
    facts, rejected = read_partition_facts(SETTINGS, partition)
    report = run_quality_checks(facts, rejected, partition, expected, runtime_config())
    for warning in report.warnings:
        ti.log.warning("DQ warning %s: %s", warning.name, warning.details)
    if not report.passed:
        # AirflowFailException = fail immediately, skip remaining retries: bad data
        # does not become good data by waiting 2 minutes and trying again.
        raise AirflowFailException(f"Data quality gate failed: {report.to_dict()['errors']}")
    return report.to_dict()  # small dict -> XCom


@dag(
    dag_id="ecom_daily_ingest",
    description="Orders + payments + FX -> fact_orders (DuckDB), one partition per day",
    # Airflow 3's "@daily" is a CronTriggerTimetable (zero-length data interval). This
    # DAG processes "yesterday" via data_interval_start, so keep interval semantics.
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,  # history is loaded deliberately with `airflow dags backfill`
    max_active_runs=3,  # at most 3 days in flight (bounds backfill pressure)
    max_active_tasks=8,  # running task instances across ALL active runs of this DAG
    dagrun_timeout=timedelta(hours=8),
    default_args=DEFAULT_ARGS,
    on_failure_callback=dag_failure_callback,
    tags=["ecommerce", "ingestion", "producer", "tier-1"],
    doc_md=__doc__,
)
def ecom_daily_ingest():
    start = EmptyOperator(task_id="start")

    # --- 1. extract: classic operators inside a TaskGroup context manager ---------------
    with TaskGroup(group_id="extract", tooltip="Wait for exports, fetch FX") as extract:
        sensor_kwargs = dict(
            fs_conn_id="fs_ecom_landing",  # AIRFLOW_CONN_FS_ECOM_LANDING -> base path
            mode="reschedule",  # free the worker slot between pokes
            poke_interval=300,  # check every 5 minutes
            timeout=int(timedelta(hours=6).total_seconds()),  # then fail -> alert
            exponential_backoff=False,
            retries=0,  # the sensor's own timeout is the retry policy
        )
        FileSensor(
            task_id="wait_for_orders",
            filepath=f"orders/dt={PARTITION_TEMPLATE}/_SUCCESS",
            **sensor_kwargs,
        )
        FileSensor(
            task_id="wait_for_payments",
            filepath=f"payments/dt={PARTITION_TEMPLATE}/_SUCCESS",
            **sensor_kwargs,
        )
        FxRatesToLandingOperator(
            task_id="fetch_fx_rates",
            partition_date=PARTITION_TEMPLATE,
            landing_dir=str(SETTINGS.landing_dir),
            pool=API_POOL,
            retries=5,  # flaky API: more attempts, exponential backoff from DEFAULT_ARGS
        )

    # --- 2. stage: TaskFlow with multiple_outputs -> each dict key is its own XCom ------
    @task(multiple_outputs=True)
    def stage_partition(data_interval_start=None) -> dict:  # noqa: ANN001
        """Landing CSV -> staging Parquet. Returns counts + countries (tiny XCom)."""
        from ecom_pipeline.extract import stage_partition as stage

        return stage(SETTINGS, to_partition(data_interval_start))

    staged = stage_partition()

    # --- 3. transform: dynamic task mapping, one task instance per country -------------
    @task_group(group_id="transform", tooltip="Fan out per country")
    def transform(countries):  # noqa: ANN001
        # Airflow can only map over a task's *return_value* XCom, not a custom key such
        # as stage_partition's "countries" (pushed by multiple_outputs=True). This tiny
        # task re-publishes the list as its own return value so we can expand over it.
        @task
        def list_countries(country_list: list) -> list:
            return list(country_list or [])

        @task(
            max_active_tis_per_dag=4,  # at most 4 country tasks at once (memory bound)
            map_index_template="{{ country_label }}",  # UI shows 'DE' not '2'
        )
        def transform_country(country: str, data_interval_start=None) -> dict:  # noqa: ANN001
            from ecom_pipeline.transform import transform_country as run

            get_current_context()["country_label"] = country
            return run(SETTINGS, to_partition(data_interval_start), country)

        return transform_country.expand(country=list_countries(countries))

    transformed = transform(staged["countries"])

    # --- 4. quality gate: a classic PythonOperator with a templated argument ----------
    quality_gate = PythonOperator(
        task_id="quality_gate",
        python_callable=_quality_gate,
        op_kwargs={"partition": PARTITION_TEMPLATE},
        retries=0,
    )

    # --- 5. load: single-writer pool, Asset outlet ------------------------------------
    with TaskGroup(group_id="load") as load:

        @task(
            pool=WAREHOUSE_POOL,
            outlets=[FACT_ORDERS],  # success => AssetEvent => reporting DAG runs
            execution_timeout=timedelta(minutes=20),
        )
        def load_partition(  # noqa: ANN001
            country_results, data_interval_start=None, run_id=None, outlet_events=None
        ) -> dict:
            from ecom_pipeline import warehouse
            from ecom_pipeline.transform import read_partition_facts

            ds = to_partition(data_interval_start)
            facts, _ = read_partition_facts(SETTINGS, ds)
            expected_rows = sum(r["rows"] for r in country_results)  # lazy XCom -> ints
            if len(facts) != expected_rows:
                raise AirflowFailException(
                    f"staging has {len(facts)} rows but transforms reported {expected_rows}"
                )
            with warehouse.connect(SETTINGS.warehouse_path) as con:
                rows = warehouse.load_partition(con, facts, ds, run_id or "manual")
            # Asset-triggered runs have no data interval in Airflow 3: tell the consumer
            # which partition changed through the event's extra.
            if outlet_events is not None:
                outlet_events[FACT_ORDERS].extra = {"ds": ds, "rows": rows}
            return {"ds": ds, "rows_loaded": rows}

        loaded = load_partition(transformed)

        summary = BashOperator(
            task_id="log_summary",
            # Jinja can read XCom too; keep it to small values like this row count.
            bash_command=(
                "echo 'Loaded "
                '{{ ti.xcom_pull(task_ids="load.load_partition")["rows_loaded"] }} '
                "rows for {{ data_interval_start | ds }} (run {{ run_id }})'"
            ),
            retries=0,
        )
        loaded >> summary

    end = EmptyOperator(task_id="end")

    start >> extract >> staged
    transformed >> quality_gate >> load >> end


ecom_daily_ingest()
