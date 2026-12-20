"""Partition helpers: turn Airflow's data interval into deterministic paths.

The golden rule of idempotent batch pipelines: **a run processes exactly the slice of
data described by its data interval, and writes exactly one partition derived from
it**. Never use ``datetime.now()`` to decide what to process: a retry tomorrow or a
backfill next month would then process the wrong day.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

PARTITION_FMT = "%Y-%m-%d"


def to_partition(value: date | datetime | str) -> str:
    """Return the ``YYYY-MM-DD`` partition key for a date, datetime or string.

    Airflow passes ``data_interval_start`` as a timezone-aware pendulum DateTime
    (a ``datetime`` subclass), so this works for it directly. Strings are validated.
    """
    if isinstance(value, datetime):
        return value.strftime(PARTITION_FMT)
    if isinstance(value, date):
        return value.strftime(PARTITION_FMT)
    if isinstance(value, str):
        return datetime.strptime(value[:10], PARTITION_FMT).strftime(PARTITION_FMT)
    raise TypeError(f"Cannot build a partition from {type(value).__name__}")


def parse_partition(ds: str) -> date:
    """Parse a partition key back to a date (raises ValueError when malformed)."""
    return datetime.strptime(ds, PARTITION_FMT).date()


def dates_between(start: str, end: str) -> list[str]:
    """Inclusive list of partition keys between ``start`` and ``end``."""
    d0, d1 = parse_partition(start), parse_partition(end)
    if d1 < d0:
        raise ValueError(f"end {end} is before start {start}")
    return [(d0 + timedelta(days=i)).strftime(PARTITION_FMT) for i in range((d1 - d0).days + 1)]


def partitions_for_interval(start: date | datetime, end: date | datetime) -> list[str]:
    """Daily partitions covered by the half-open interval ``[start, end)``.

    A zero-length interval (e.g. a manual trigger) maps to the last complete day.
    """
    d0 = start.date() if isinstance(start, datetime) else start
    d1 = end.date() if isinstance(end, datetime) else end
    if d1 < d0:
        raise ValueError("interval end is before its start")
    if d1 == d0:
        return [(d0 - timedelta(days=1)).strftime(PARTITION_FMT)]
    return [(d0 + timedelta(days=i)).strftime(PARTITION_FMT) for i in range((d1 - d0).days)]


def partitions_from_events(
    extras: Iterable[Mapping[str, Any] | None], fallback: date | datetime | None = None
) -> list[str]:
    """Sorted, de-duplicated partitions named by asset events' ``extra["ds"]``.

    Used by the Asset-triggered reporting DAG. In Airflow 3 such runs have no data
    interval, so the producer attaches ``{"ds": ...}`` to each event. When several
    producer runs finish before the consumer starts, Airflow *coalesces* their events
    into one consumer run, so the consumer must handle several days. With no usable
    event (a manual trigger), fall back to the day before ``fallback``.
    """
    days = {to_partition(e["ds"]) for e in extras if e and e.get("ds")}
    if days:
        return sorted(days)
    if fallback is None:
        raise ValueError("no asset event carried a 'ds' and no fallback date was given")
    return partitions_for_interval(fallback, fallback)


def partition_dir(base: Path, dataset: str, ds: str) -> Path:
    """Hive-style directory: ``<base>/<dataset>/dt=<ds>``."""
    return Path(base) / dataset / f"dt={to_partition(ds)}"


def country_file(base: Path, dataset: str, ds: str, country: str) -> Path:
    """One file per (partition, country): ``.../dt=<ds>/country=<CC>.parquet``."""
    return partition_dir(base, dataset, ds) / f"country={country.upper()}.parquet"
