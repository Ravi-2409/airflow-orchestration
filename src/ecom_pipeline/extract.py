"""Extract / stage step: landing CSVs -> typed-later staging Parquet (bronze copy).

``stage_partition`` is the *owner* of a partition's staging area. It deletes any
staging output left by a previous attempt before writing new files. That is what
makes the downstream mapped tasks idempotent even if, say, a country disappears from
the data between two runs (otherwise a stale ``country=XX.parquet`` would survive).
"""

from __future__ import annotations

import shutil
from pathlib import Path

from ecom_pipeline.config import Settings
from ecom_pipeline.fsutil import read_json, write_json
from ecom_pipeline.io import read_csv_as_strings, write_parquet
from ecom_pipeline.mock_data import ORDER_FIELDS, PAYMENT_FIELDS
from ecom_pipeline.partitions import partition_dir


class SchemaError(ValueError):
    """Upstream file does not have the agreed columns (a data contract violation)."""


class MissingInputError(FileNotFoundError):
    """Expected landing file is not there (the sensor should have prevented this)."""


class EmptyInputError(ValueError):
    """The export exists but has no rows. Fail loudly instead of silently skipping:
    mapping over an empty country list would skip every downstream task."""


STAGED_DATASETS = ("raw_orders", "raw_payments", "fact_orders", "rejected_orders")


def check_columns(columns: list[str], required: list[str], source: str) -> None:
    missing = [c for c in required if c not in columns]
    if missing:
        raise SchemaError(f"{source}: missing required columns {missing}")


def _landing_file(settings: Settings, dataset: str, ds: str, filename: str) -> Path:
    path = partition_dir(settings.landing_dir, dataset, ds) / filename
    marker = path.parent / "_SUCCESS"
    if not marker.exists() or not path.exists():
        raise MissingInputError(f"{path} (or its _SUCCESS marker) does not exist")
    return path


def reset_staging(settings: Settings, ds: str) -> None:
    """Remove every staging output of partition ``ds`` (safe to call repeatedly)."""
    for dataset in STAGED_DATASETS:
        shutil.rmtree(partition_dir(settings.staging_dir, dataset, ds), ignore_errors=True)


def stage_partition(settings: Settings, ds: str) -> dict[str, object]:
    """Copy one day of landing CSVs into staging Parquet and return small metadata.

    The return value goes to XCom, so it is deliberately tiny: counts and the list of
    countries to fan out over. The data itself stays on disk (or object storage).
    """
    orders_path = _landing_file(settings, "orders", ds, "orders.csv")
    payments_path = _landing_file(settings, "payments", ds, "payments.csv")

    orders = read_csv_as_strings(orders_path)
    payments = read_csv_as_strings(payments_path)
    check_columns(list(orders.columns), ORDER_FIELDS, str(orders_path))
    check_columns(list(payments.columns), PAYMENT_FIELDS, str(payments_path))
    if orders.empty:
        raise EmptyInputError(f"{orders_path} has a header but no rows")

    reset_staging(settings, ds)
    write_parquet(orders, partition_dir(settings.staging_dir, "raw_orders", ds) / "data.parquet")
    write_parquet(
        payments, partition_dir(settings.staging_dir, "raw_payments", ds) / "data.parquet"
    )

    countries = sorted(
        {str(c).strip().upper() for c in orders["country"].dropna() if str(c).strip()}
    )
    return {
        "ds": ds,
        "orders_rows": int(len(orders)),
        "payments_rows": int(len(payments)),
        "countries": countries,
    }


def fx_rates_path(landing_dir: Path, ds: str) -> Path:
    return partition_dir(landing_dir, "fx_rates", ds) / "rates.json"


def write_fx_rates(landing_dir: Path, ds: str, payload: dict) -> Path:
    """Persist the API response so that a re-run of *transform* never re-calls the API.

    Landing raw API responses is a key orchestration pattern: extraction and
    transformation can then be retried independently.
    """
    return write_json(fx_rates_path(landing_dir, ds), payload)


def load_fx_rates(landing_dir: Path, ds: str) -> dict[str, float]:
    path = fx_rates_path(landing_dir, ds)
    if not path.exists():
        raise MissingInputError(f"FX rates for {ds} not found at {path}")
    payload = read_json(path)
    if payload.get("base") != "USD":
        raise SchemaError(f"{path}: expected base USD, got {payload.get('base')!r}")
    return {str(k): float(v) for k, v in payload["rates"].items()}
