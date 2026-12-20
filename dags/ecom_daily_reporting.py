"""
### ecom_daily_reporting (consumer DAG, data-aware scheduling)

Runs whenever `ecom_daily_ingest` successfully updates the `FACT_ORDERS` Asset -
no cron, no ExternalTaskSensor, no guessing how long ingestion takes.

* **resolve_partitions** - if several producer runs finished before this DAG started
  (e.g. during a backfill), Airflow *coalesces* their events into ONE consumer run.
  Asset-triggered runs have no data interval in Airflow 3, so the days to report come
  from the `ds` each producer attached to its event (`triggering_asset_events`).
* **build_report** - dynamic task mapping over the days (pool: single DuckDB writer).
* **route_alerts** - `@task.branch`: alert on revenue anomalies, otherwise all-clear.
* **done** - joins both branches with trigger rule `none_failed_min_one_success`.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TaskGroup, TriggerRule, dag, get_current_context, task

from ecom_airflow.assets import DAILY_SALES_REPORT, FACT_ORDERS
from ecom_airflow.defaults import DEFAULT_ARGS, SETTINGS, WAREHOUSE_POOL, runtime_config
from ecom_pipeline.alerting import dag_failure_callback
from ecom_pipeline.partitions import partitions_from_events


@dag(
    dag_id="ecom_daily_reporting",
    description="Daily KPI report + anomaly alerting, triggered by fact_orders updates",
    schedule=[FACT_ORDERS],  # data-aware: run after the Asset is updated
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={**DEFAULT_ARGS, "retries": 2},
    on_failure_callback=dag_failure_callback,
    tags=["ecommerce", "reporting", "consumer", "tier-2"],
    doc_md=__doc__,
)
def ecom_daily_reporting():
    @task
    def resolve_partitions(triggering_asset_events=None, dag_run=None) -> list[str]:  # noqa: ANN001
        """Days updated by the triggering producer runs (see partitions_from_events)."""
        extras = [
            event.extra for events in (triggering_asset_events or {}).values() for event in events
        ]
        # Manual trigger (no events): report the last complete day before the run.
        days = partitions_from_events(extras, fallback=dag_run.run_after if dag_run else None)
        print(f"Reporting on {len(days)} day(s): {days}")
        return days  # a short list of strings: perfect XCom material

    @task(pool=WAREHOUSE_POOL, map_index_template="{{ report_day }}", outlets=[DAILY_SALES_REPORT])
    def build_report(partition: str) -> dict:
        from ecom_pipeline.pipeline import report_partition

        get_current_context()["report_day"] = partition
        result = report_partition(SETTINGS, partition, runtime_config())
        # Return metadata only; the report itself is a file, not an XCom.
        return {
            "ds": partition,
            "gross_revenue_usd": result["kpis"]["gross_revenue_usd"],
            "anomalies": result["anomalies"],
            "report_path": result["paths"]["markdown"],
        }

    @task.branch
    def route_alerts(reports: list[dict]) -> str:
        """Return the task_id to follow; every other direct downstream gets skipped."""
        if any(r["anomalies"] for r in reports):
            return "alerting.send_anomaly_alert"
        return "alerting.all_clear"

    @task
    def send_anomaly_alert(reports: list[dict]) -> int:
        from ecom_pipeline.alerting import format_anomaly_alert, send_alert

        anomalies = [a for r in reports for a in r["anomalies"]]
        send_alert(format_anomaly_alert(anomalies), SETTINGS.alert_webhook_url or None)
        return len(anomalies)

    days = resolve_partitions()
    reports = build_report.expand(partition=days)

    # Tasks created inside the TaskGroup get the 'alerting.' prefix in their task_id.
    with TaskGroup(group_id="alerting", tooltip="Exactly one branch runs") as alerting:
        send_anomaly_alert(reports)
        EmptyOperator(task_id="all_clear")

    # Without this trigger rule 'done' would be skipped, because one branch always is.
    done = EmptyOperator(task_id="done", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    route_alerts(reports) >> alerting >> done


ecom_daily_reporting()
