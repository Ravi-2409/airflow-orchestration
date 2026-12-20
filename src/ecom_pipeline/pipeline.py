"""The whole daily pipeline as plain function calls, with no orchestrator.

``run_partition`` executes exactly the same steps, in the same order, as the
``ecom_daily_ingest`` + ``ecom_daily_reporting`` DAGs. It exists for three reasons:

1. it proves the DAGs are thin wrappers: all logic lives in this package;
2. it gives an end-to-end integration test that runs in CI in a few seconds;
3. it lets you run the pipeline on a laptop without Docker (``make run``).

What it does *not* give you is everything an orchestrator adds: scheduling, retries,
parallelism, sensors, backfills, alerting, history and a UI. Comparing this file with
``dags/ecom_daily_ingest.py`` is a good way to see what Airflow is for.
"""

from __future__ import annotations

import logging
import shutil
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

from ecom_pipeline import reporting, warehouse
from ecom_pipeline.config import RuntimeConfig, Settings
from ecom_pipeline.extract import fx_rates_path, stage_partition, write_fx_rates
from ecom_pipeline.mock_data import generate_fx_rates
from ecom_pipeline.partitions import parse_partition
from ecom_pipeline.quality import run_quality_checks
from ecom_pipeline.transform import read_partition_facts, transform_country

log = logging.getLogger(__name__)

FxProvider = Callable[[str], dict]


def ingest_partition(
    settings: Settings,
    ds: str,
    fx_provider: FxProvider = generate_fx_rates,
    config: RuntimeConfig | None = None,
    run_id: str = "local",
) -> dict[str, object]:
    """extract -> transform (per country) -> quality gate -> load. Returns a summary."""
    cfg = config or RuntimeConfig()
    if not fx_rates_path(settings.landing_dir, ds).exists():
        write_fx_rates(settings.landing_dir, ds, fx_provider(ds))

    staged = stage_partition(settings, ds)
    per_country = [transform_country(settings, ds, c) for c in staged["countries"]]  # type: ignore[union-attr]

    facts, rejected = read_partition_facts(settings, ds)
    report = run_quality_checks(facts, rejected, ds, staged["countries"], cfg)  # type: ignore[arg-type]
    report.raise_for_errors()

    with warehouse.connect(settings.warehouse_path) as con:
        rows = warehouse.load_partition(con, facts, ds, run_id)
    log.info("loaded %s rows for %s", rows, ds)
    return {
        "ds": ds,
        "staged": staged,
        "countries": per_country,
        "quality": report.to_dict(),
        "rows_loaded": rows,
    }


def report_partition(
    settings: Settings, ds: str, config: RuntimeConfig | None = None
) -> dict[str, object]:
    """KPIs + anomaly detection + report files for one loaded day."""
    with warehouse.connect(settings.warehouse_path) as con:
        kpis = reporting.daily_kpis(con, ds)
        anomalies = reporting.detect_anomalies(con, ds, config)
    paths = reporting.write_report(settings.reports_dir, kpis, anomalies)
    return {"ds": ds, "kpis": kpis, "anomalies": anomalies, "paths": paths}


def run_partition(
    settings: Settings,
    ds: str,
    fx_provider: FxProvider = generate_fx_rates,
    config: RuntimeConfig | None = None,
) -> dict[str, object]:
    ingest = ingest_partition(settings, ds, fx_provider, config)
    report = report_partition(settings, ds, config)
    return {"ingest": ingest, "report": report}


def apply_retention(
    settings: Settings, as_of: str, keep_days: int, dry_run: bool = False
) -> list[str]:
    """Delete landing/staging partitions older than ``keep_days`` before ``as_of``.

    ``as_of`` comes from the DAG run's logical date, *not* from the wall clock, so a
    backfilled maintenance run deletes what it would have deleted on that day.
    The warehouse is never touched: it is the system of record.
    """
    cutoff = parse_partition(as_of) - timedelta(days=keep_days)
    removed: list[str] = []
    for root in (settings.landing_dir, settings.staging_dir):
        if not root.exists():
            continue
        for part in sorted(Path(root).glob("*/dt=*")):
            try:
                day = parse_partition(part.name.removeprefix("dt="))
            except ValueError:
                continue
            if day < cutoff:
                removed.append(str(part))
                if not dry_run:
                    shutil.rmtree(part, ignore_errors=True)
    return removed
