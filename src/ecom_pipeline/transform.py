"""Transform step: clean orders, aggregate payments, convert currency, build the fact.

All functions here are *pure* (DataFrame in, DataFrame out) except
``transform_country``, which wires them to files. Pure functions are trivial to unit
test (see ``tests/test_transform.py``) and deterministic: the same input always gives
the same output, which is the second half of idempotency.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from ecom_pipeline.config import Settings
from ecom_pipeline.extract import load_fx_rates
from ecom_pipeline.io import read_parquet, write_parquet
from ecom_pipeline.mock_data import COUNTRY_CURRENCY
from ecom_pipeline.partitions import country_file, parse_partition, partition_dir

VALID_STATUSES = {"placed", "cancelled"}
FACT_COLUMNS = [
    "order_id",
    "order_date",
    "order_ts",
    "country",
    "customer_id",
    "status",
    "currency",
    "amount_local",
    "fx_rate",
    "amount_usd",
    "net_paid_usd",
    "n_payments",
    "payment_status",
]
REJECT_COLUMNS = ["order_id", "country", "reject_reason", "raw_amount", "raw_order_ts"]


class MissingFxRateError(KeyError):
    """A supported currency has no exchange rate: reference data is incomplete."""


@dataclass
class CleanResult:
    valid: pd.DataFrame
    rejected: pd.DataFrame


def _text(series: pd.Series) -> pd.Series:
    """Normalise a text column to stripped strings with real missing values."""
    return series.astype("string").str.strip().replace("", pd.NA)


def _utc_naive(series: pd.Series) -> pd.Series:
    """Parse ISO timestamps to timezone-naive UTC (unparseable -> NaT)."""
    parsed = pd.to_datetime(series, utc=True, errors="coerce", format="ISO8601")
    return parsed.dt.tz_convert(None)


def dedupe_latest(df: pd.DataFrame, key: str, order_by: str) -> pd.DataFrame:
    """Keep the most recent version of each key (last-writer-wins).

    Sorting with a stable algorithm and a tie-breaker on the key makes the result
    deterministic even when two versions share the same ``order_by`` value.
    """
    ordered = df.sort_values([key, order_by], kind="mergesort", na_position="first")
    return ordered.drop_duplicates(subset=[key], keep="last").reset_index(drop=True)


def clean_orders(raw: pd.DataFrame, ds: str) -> CleanResult:
    """Type-cast, de-duplicate and validate raw orders for partition ``ds``.

    Bad rows are *quarantined* with a reason rather than dropped silently or allowed
    to crash the run. The data-quality gate later decides whether the reject ratio is
    acceptable.
    """
    df = pd.DataFrame(
        {
            "order_id": _text(raw["order_id"]),
            "customer_id": _text(raw["customer_id"]),
            "country": _text(raw["country"]).str.upper(),
            "currency": _text(raw["currency"]).str.upper(),
            "status": _text(raw["status"]).str.lower(),
            "raw_amount": _text(raw["amount"]),
            "raw_order_ts": _text(raw["order_ts"]),
            "amount_local": pd.to_numeric(raw["amount"], errors="coerce").astype("float64"),
            "order_ts": _utc_naive(raw["order_ts"]),
            "updated_at": _utc_naive(raw["updated_at"]),
        }
    )
    df = df[df["order_id"].notna()]
    df = dedupe_latest(df, key="order_id", order_by="updated_at")

    day = parse_partition(ds)
    expected_currency = df["country"].map(COUNTRY_CURRENCY)
    conditions = [
        df["customer_id"].isna().to_numpy(dtype=bool),
        (df["amount_local"].isna() | (df["amount_local"] < 0)).to_numpy(dtype=bool),
        (expected_currency.isna() | (df["currency"] != expected_currency))
        .fillna(True)
        .to_numpy(dtype=bool),
        df["order_ts"].isna().to_numpy(dtype=bool),
        (df["order_ts"].dt.date != day).to_numpy(dtype=bool),
        (~df["status"].isin(VALID_STATUSES)).fillna(True).to_numpy(dtype=bool),
    ]
    reasons = [
        "missing_customer_id",
        "invalid_amount",
        "unknown_currency",
        "invalid_timestamp",
        "out_of_partition",
        "invalid_status",
    ]
    df["reject_reason"] = np.select(conditions, reasons, default="")

    bad = df["reject_reason"] != ""
    rejected = df.loc[bad, REJECT_COLUMNS].reset_index(drop=True)
    valid = df.loc[~bad].drop(columns=["reject_reason", "raw_amount", "raw_order_ts"])
    valid = valid.assign(order_date=valid["order_ts"].dt.strftime("%Y-%m-%d"))
    return CleanResult(valid=valid.reset_index(drop=True), rejected=rejected)


def aggregate_payments(raw: pd.DataFrame) -> pd.DataFrame:
    """One row per order: captured, refunded and net paid amounts (local currency)."""
    cols = ["order_id", "n_payments", "captured", "refunded", "net_paid_local"]
    if raw.empty:
        return pd.DataFrame(columns=cols)
    df = pd.DataFrame(
        {
            "payment_id": _text(raw["payment_id"]),
            "order_id": _text(raw["order_id"]),
            "status": _text(raw["status"]).str.lower(),
            "amount": pd.to_numeric(raw["amount"], errors="coerce").fillna(0.0),
        }
    )
    df = df.dropna(subset=["payment_id", "order_id"]).drop_duplicates(subset=["payment_id"])
    df["captured"] = np.where(df["status"] == "captured", df["amount"], 0.0)
    df["refunded"] = np.where(df["status"] == "refunded", df["amount"], 0.0)
    agg = (
        df.groupby("order_id", sort=True)
        .agg(
            n_payments=("payment_id", "count"),
            captured=("captured", "sum"),
            refunded=("refunded", "sum"),
        )
        .reset_index()
    )
    agg["net_paid_local"] = agg["captured"] - agg["refunded"]
    return agg[cols]


def payment_status(amount: pd.Series, net_paid: pd.Series, refunded: pd.Series) -> np.ndarray:
    """Classify each order as paid / partial / refunded / unpaid."""
    tol = 0.01
    return np.select(
        [
            ((refunded > 0) & (net_paid <= tol)).to_numpy(dtype=bool),
            (net_paid >= amount - tol).to_numpy(dtype=bool),
            (net_paid > tol).to_numpy(dtype=bool),
        ],
        ["refunded", "paid", "partial"],
        default="unpaid",
    )


def convert_to_usd(df: pd.DataFrame, rates: dict[str, float]) -> pd.DataFrame:
    """Add ``fx_rate`` (units per USD) and ``amount_usd``. Fails loudly on gaps."""
    missing = sorted(set(df["currency"].dropna()) - set(rates))
    if missing:
        raise MissingFxRateError(f"no FX rate for currencies {missing}")
    out = df.copy()
    out["fx_rate"] = out["currency"].map(rates).astype("float64")
    out["amount_usd"] = (out["amount_local"] / out["fx_rate"]).round(2)
    return out


def build_fact_orders(
    orders: pd.DataFrame, payments_agg: pd.DataFrame, rates: dict[str, float]
) -> pd.DataFrame:
    """Join clean orders with their payment summary and convert to USD."""
    if orders.empty:
        return pd.DataFrame({c: pd.Series(dtype="object") for c in FACT_COLUMNS})
    merged = orders.merge(payments_agg, on="order_id", how="left", validate="one_to_one")
    for col in ("captured", "refunded", "net_paid_local"):
        merged[col] = merged[col].astype("float64").fillna(0.0)
    merged["n_payments"] = merged["n_payments"].fillna(0).astype("int64")
    merged = convert_to_usd(merged, rates)
    merged["net_paid_usd"] = (merged["net_paid_local"] / merged["fx_rate"]).round(2)
    merged["payment_status"] = payment_status(
        merged["amount_local"], merged["net_paid_local"], merged["refunded"]
    )
    # cancelled orders are never "unpaid" in a way finance cares about
    merged.loc[merged["status"] == "cancelled", "payment_status"] = "not_applicable"
    fact = merged[FACT_COLUMNS].sort_values("order_id", kind="mergesort")
    for col in ("order_id", "order_date", "country", "customer_id", "status", "currency"):
        fact[col] = fact[col].astype(str)
    fact["payment_status"] = fact["payment_status"].astype(str)
    return fact.reset_index(drop=True)


def transform_country(settings: Settings, ds: str, country: str) -> dict[str, object]:
    """Build ``fact_orders`` for one (partition, country) slice and return metadata.

    This is the unit of work the DAG fans out over with dynamic task mapping. It only
    reads the staged inputs and only writes its own two files, so many countries can
    run in parallel without stepping on each other.
    """
    country = country.upper()
    raw_orders = read_parquet(
        partition_dir(settings.staging_dir, "raw_orders", ds) / "data.parquet"
    )
    raw_payments = read_parquet(
        partition_dir(settings.staging_dir, "raw_payments", ds) / "data.parquet"
    )
    raw_orders = raw_orders[raw_orders["country"].astype("string").str.upper() == country]

    cleaned = clean_orders(raw_orders, ds)
    order_ids = set(cleaned.valid["order_id"])
    payments = raw_payments[raw_payments["order_id"].isin(order_ids)]
    fact = build_fact_orders(
        cleaned.valid, aggregate_payments(payments), load_fx_rates(settings.landing_dir, ds)
    )

    fact_path = write_parquet(fact, country_file(settings.staging_dir, "fact_orders", ds, country))
    rejected_path = write_parquet(
        cleaned.rejected, country_file(settings.staging_dir, "rejected_orders", ds, country)
    )
    return {
        "country": country,
        "rows": int(len(fact)),
        "rejected": int(len(cleaned.rejected)),
        "fact_path": str(fact_path),
        "rejected_path": str(rejected_path),
    }


def read_partition_facts(settings: Settings, ds: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read every country file of a partition: (facts, rejected)."""
    fact_files = sorted(partition_dir(settings.staging_dir, "fact_orders", ds).glob("*.parquet"))
    rej_files = sorted(partition_dir(settings.staging_dir, "rejected_orders", ds).glob("*.parquet"))
    facts = read_parquet(fact_files) if fact_files else pd.DataFrame(columns=FACT_COLUMNS)
    rejected = read_parquet(rej_files) if rej_files else pd.DataFrame(columns=REJECT_COLUMNS)
    return facts, rejected
