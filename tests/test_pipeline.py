"""End-to-end tests of the orchestrator-free pipeline (same steps as the DAGs)."""

import json

import duckdb
import pytest

from ecom_pipeline.config import RuntimeConfig
from ecom_pipeline.extract import (
    EmptyInputError,
    MissingInputError,
    SchemaError,
    stage_partition,
)
from ecom_pipeline.mock_data import write_landing_partition
from ecom_pipeline.partitions import dates_between, partition_dir
from ecom_pipeline.pipeline import apply_retention, ingest_partition, report_partition
from ecom_pipeline.quality import DataQualityError
from ecom_pipeline.transform import read_partition_facts, transform_country


def test_stage_requires_success_marker(settings, landed):
    (partition_dir(settings.landing_dir, "orders", landed) / "_SUCCESS").unlink()
    with pytest.raises(MissingInputError):
        stage_partition(settings, landed)


def test_stage_enforces_the_column_contract(settings, landed):
    path = partition_dir(settings.landing_dir, "orders", landed) / "orders.csv"
    text = path.read_text().replace("customer_id", "cust_id", 1)
    path.write_text(text)
    with pytest.raises(SchemaError):
        stage_partition(settings, landed)


def test_stage_fails_loudly_on_an_empty_export(settings, landed):
    path = partition_dir(settings.landing_dir, "orders", landed) / "orders.csv"
    path.write_text(path.read_text().splitlines()[0] + "\n")  # header only
    with pytest.raises(EmptyInputError):
        stage_partition(settings, landed)


def test_stage_returns_small_metadata(settings, landed):
    meta = stage_partition(settings, landed)
    assert meta["countries"] == ["BR", "DE", "FR", "GB", "IN", "JP", "US"]
    assert len(json.dumps(meta)) < 500, "XCom payloads must stay tiny"


def test_restaging_removes_stale_country_outputs(settings, landed):
    stage_partition(settings, landed)
    transform_country(settings, landed, "DE")
    stale = partition_dir(settings.staging_dir, "fact_orders", landed) / "country=ZZ.parquet"
    stale.write_bytes(b"left over from a previous attempt")
    stage_partition(settings, landed)
    assert not stale.exists()


def test_ingest_is_idempotent_end_to_end(settings, landed):
    first = ingest_partition(settings, landed)
    second = ingest_partition(settings, landed, run_id="retry")
    assert first["rows_loaded"] == second["rows_loaded"] > 1000
    with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
        total = con.execute("SELECT count(*), count(DISTINCT order_id) FROM mart.fact_orders")
        rows, distinct = total.fetchone()
    assert rows == distinct == first["rows_loaded"]
    assert first["quality"]["passed"]


def test_per_country_outputs_add_up(settings, landed):
    staged = stage_partition(settings, landed)
    results = [transform_country(settings, landed, c) for c in staged["countries"]]
    facts, rejected = read_partition_facts(settings, landed)
    assert sum(r["rows"] for r in results) == len(facts)
    assert sum(r["rejected"] for r in results) == len(rejected)
    assert set(rejected["reject_reason"]) <= {
        "missing_customer_id",
        "invalid_amount",
        "unknown_currency",
        "out_of_partition",
    }


def test_quality_gate_blocks_the_load(settings, landed):
    strict = RuntimeConfig(max_reject_ratio=0.0)
    with pytest.raises(DataQualityError):
        ingest_partition(settings, landed, config=strict)
    assert not settings.warehouse_path.exists(), "nothing may be published"


def test_reporting_flags_the_simulated_outage(settings):
    days = dates_between("2026-01-09", "2026-01-13")
    for ds in days:
        write_landing_partition(settings.landing_dir, ds, include_fx=True)
        ingest_partition(settings, ds)
    normal = report_partition(settings, "2026-01-12")
    outage = report_partition(settings, "2026-01-13")
    assert normal["anomalies"] == []
    scopes = {a["scope"] for a in outage["anomalies"]}
    assert "GB" in scopes
    assert outage["kpis"]["orders"] > 0
    md = (settings.reports_dir / "daily_sales" / "dt=2026-01-13" / "report.md").read_text()
    assert "GB" in md and "Anomalies" in md


def test_retention_uses_logical_date_not_wall_clock(settings):
    for ds in ("2026-01-01", "2026-01-20"):
        write_landing_partition(settings.landing_dir, ds)
    dry = apply_retention(settings, as_of="2026-02-01", keep_days=30, dry_run=True)
    assert len(dry) == 2  # orders + payments of 2026-01-01
    assert (settings.landing_dir / "orders" / "dt=2026-01-01").exists()
    removed = apply_retention(settings, as_of="2026-02-01", keep_days=30)
    assert removed == dry
    assert not (settings.landing_dir / "orders" / "dt=2026-01-01").exists()
    assert (settings.landing_dir / "orders" / "dt=2026-01-20").exists()
