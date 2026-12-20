from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from ecom_pipeline.partitions import (
    country_file,
    dates_between,
    partition_dir,
    partitions_for_interval,
    partitions_from_events,
    to_partition,
)


def test_to_partition_accepts_datetime_date_and_string():
    aware = datetime(2026, 1, 3, 0, 0, tzinfo=timezone.utc)
    assert to_partition(aware) == "2026-01-03"
    assert to_partition(date(2026, 1, 3)) == "2026-01-03"
    assert to_partition("2026-01-03T00:00:00+00:00") == "2026-01-03"


def test_to_partition_rejects_garbage():
    with pytest.raises(ValueError):
        to_partition("yesterday")
    with pytest.raises(TypeError):
        to_partition(20260103)  # type: ignore[arg-type]


def test_dates_between_is_inclusive_and_ordered():
    assert dates_between("2026-01-30", "2026-02-02") == [
        "2026-01-30",
        "2026-01-31",
        "2026-02-01",
        "2026-02-02",
    ]
    with pytest.raises(ValueError):
        dates_between("2026-01-02", "2026-01-01")


def test_interval_of_one_scheduled_daily_run_is_one_partition():
    start = datetime(2026, 1, 3, tzinfo=timezone.utc)
    end = datetime(2026, 1, 4, tzinfo=timezone.utc)
    assert partitions_for_interval(start, end) == ["2026-01-03"]


def test_coalesced_dataset_runs_cover_every_day():
    # Three producer runs (Jan 3, 4, 5) coalesced into one consumer run.
    start = datetime(2026, 1, 3, tzinfo=timezone.utc)
    end = datetime(2026, 1, 6, tzinfo=timezone.utc)
    assert partitions_for_interval(start, end) == ["2026-01-03", "2026-01-04", "2026-01-05"]


def test_zero_length_interval_means_last_complete_day():
    moment = datetime(2026, 1, 6, 9, 30, tzinfo=timezone.utc)
    assert partitions_for_interval(moment, moment) == ["2026-01-05"]


def test_paths_are_hive_style():
    base = Path("/lake")
    assert partition_dir(base, "orders", "2026-01-03") == Path("/lake/orders/dt=2026-01-03")
    assert country_file(base, "fact", "2026-01-03", "de").name == "country=DE.parquet"


def test_partitions_from_events_dedupes_and_sorts():
    extras = [{"ds": "2026-01-05"}, {"ds": "2026-01-03"}, {"ds": "2026-01-05"}, None, {}]
    assert partitions_from_events(extras) == ["2026-01-03", "2026-01-05"]


def test_partitions_from_events_falls_back_to_previous_day():
    moment = datetime(2026, 1, 6, 0, 5)
    assert partitions_from_events([], fallback=moment) == ["2026-01-05"]
    with pytest.raises(ValueError):
        partitions_from_events([{}])
