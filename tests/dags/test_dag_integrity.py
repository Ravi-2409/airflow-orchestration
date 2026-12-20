"""DAG integrity tests: the cheapest, highest-value tests for any Airflow repo.

They catch, before deploy: import errors (a broken DAG silently disappears from the
UI), cycles, missing retries/owners/tags, wrong Asset wiring, unknown task ids in
branches, and slow parsing caused by top-level code.
"""

from __future__ import annotations

import pytest

pytest.importorskip("airflow")

EXPECTED_DAGS = {"ecom_daily_ingest", "ecom_daily_reporting", "ecom_maintenance"}


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"import errors: {dagbag.import_errors}"


def test_expected_dags_are_loaded(dagbag):
    assert EXPECTED_DAGS <= set(dagbag.dag_ids)


def test_no_cycles(dagbag):
    from airflow.utils.dag_cycle_tester import check_cycle

    for dag in dagbag.dags.values():
        check_cycle(dag)  # raises AirflowDagCycleException on a cycle


@pytest.mark.parametrize("dag_id", sorted(EXPECTED_DAGS))
def test_default_args_and_metadata(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag.tags, "every DAG needs tags (UI filtering, ownership)"
    assert dag.default_args.get("owner") == "data-platform"
    assert dag.default_args.get("retries", 0) >= 1
    assert dag.default_args.get("execution_timeout") is not None
    assert dag.default_args.get("on_failure_callback") is not None
    assert dag.catchup is False
    assert dag.doc_md, "document the DAG for on-call engineers"


def test_every_task_has_a_timeout_and_owner(dagbag):
    for dag_id in EXPECTED_DAGS:
        for task in dagbag.get_dag(dag_id).tasks:
            if task.task_type.endswith("Sensor"):
                continue  # sensors are bounded by their own `timeout`
            assert task.execution_timeout is not None, f"{dag_id}.{task.task_id}"
            assert task.owner == "data-platform"


def test_ingest_structure(dagbag):
    dag = dagbag.get_dag("ecom_daily_ingest")
    ids = set(dag.task_ids)
    assert {
        "extract.wait_for_orders",
        "extract.wait_for_payments",
        "extract.fetch_fx_rates",
        "stage_partition",
        "transform.transform_country",
        "quality_gate",
        "load.load_partition",
        "load.log_summary",
    } <= ids
    # sensors must not hold a worker slot while waiting
    for sensor_id in ("extract.wait_for_orders", "extract.wait_for_payments"):
        assert dag.get_task(sensor_id).mode == "reschedule"
    # the quality gate sits between transform and load
    gate = dag.get_task("quality_gate")
    assert "transform.transform_country" in gate.upstream_task_ids
    assert "load.load_partition" in gate.downstream_task_ids
    # the warehouse writer is serialised by the 1-slot pool
    assert dag.get_task("load.load_partition").pool == "duckdb_warehouse"
    assert dag.get_task("extract.fetch_fx_rates").pool == "mock_api"


def test_transform_is_dynamically_mapped(dagbag):
    from airflow.sdk.definitions.mappedoperator import MappedOperator

    task = dagbag.get_dag("ecom_daily_ingest").get_task("transform.transform_country")
    assert isinstance(task, MappedOperator)


def test_asset_wiring_between_producer_and_consumer(dagbag):
    from ecom_airflow.assets import FACT_ORDERS

    load = dagbag.get_dag("ecom_daily_ingest").get_task("load.load_partition")
    assert FACT_ORDERS in load.outlets
    condition = dagbag.get_dag("ecom_daily_reporting").timetable.asset_condition  # AssetAll
    uris = {asset.uri for asset in condition.objects}
    assert FACT_ORDERS.uri in uris


def test_ingest_keeps_daily_data_intervals(dagbag):
    from airflow.timetables.interval import CronDataIntervalTimetable

    timetable = dagbag.get_dag("ecom_daily_ingest").timetable
    assert isinstance(timetable, CronDataIntervalTimetable), "partitions need an interval"


def test_branch_targets_exist_and_join_rule(dagbag):
    dag = dagbag.get_dag("ecom_daily_reporting")
    route = dag.get_task("route_alerts")
    assert route.downstream_task_ids == {"alerting.send_anomaly_alert", "alerting.all_clear"}
    assert dag.get_task("done").trigger_rule == "none_failed_min_one_success"


def test_dag_files_parse_fast(dagbag):
    """Top-level code runs on every parse; keep each file well under a second."""
    slow = {s.file: s.duration for s in dagbag.dagbag_stats if _seconds(s.duration) > 2.0}
    assert not slow, f"slow DAG files: {slow}"


def _seconds(duration) -> float:
    return duration.total_seconds() if hasattr(duration, "total_seconds") else float(duration)
