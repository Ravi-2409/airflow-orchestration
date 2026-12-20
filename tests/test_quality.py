import pandas as pd
import pytest

from ecom_pipeline.config import RuntimeConfig
from ecom_pipeline.quality import DataQualityError, run_quality_checks

DS = "2026-01-05"


def facts(n=10, **overrides):
    df = pd.DataFrame(
        {
            "order_id": [f"O{i}" for i in range(n)],
            "order_date": [DS] * n,
            "customer_id": ["C1"] * n,
            "country": ["DE"] * n,
            "status": ["placed"] * n,
            "amount_usd": [10.0] * n,
            "fx_rate": [0.9] * n,
            "payment_status": ["paid"] * n,
        }
    )
    for col, value in overrides.items():
        df[col] = value
    return df


def rejected(n):
    return pd.DataFrame({"order_id": [f"R{i}" for i in range(n)]})


def names(results):
    return {r.name for r in results}


def test_clean_partition_passes():
    report = run_quality_checks(facts(), rejected(0), DS, ["DE"])
    assert report.passed
    assert not report.warnings
    assert report.to_dict()["n_checks"] >= 7


def test_empty_partition_is_an_error():
    report = run_quality_checks(facts(0), rejected(0), DS)
    assert names(report.errors) == {"min_row_count"}
    with pytest.raises(DataQualityError):
        report.raise_for_errors()


def test_duplicates_nulls_negatives_and_wrong_day_are_errors():
    df = facts(4)
    df.loc[1, "order_id"] = "O0"
    df.loc[2, "customer_id"] = None
    df.loc[3, "amount_usd"] = -1.0
    df.loc[0, "order_date"] = "2026-01-04"
    report = run_quality_checks(df, rejected(0), DS)
    assert names(report.errors) == {
        "unique_order_id",
        "not_null_keys",
        "non_negative_amount",
        "partition_match",
    }


def test_reject_ratio_threshold_is_configurable():
    report = run_quality_checks(facts(90), rejected(10), DS)  # 10% rejected
    assert "reject_ratio" in names(report.errors)
    lenient = run_quality_checks(
        facts(90), rejected(10), DS, config=RuntimeConfig(max_reject_ratio=0.2)
    )
    assert lenient.passed


def test_warnings_do_not_block():
    df = facts(10, payment_status=["unpaid"] * 5 + ["paid"] * 5)
    report = run_quality_checks(df, rejected(0), DS, ["DE", "FR"])
    assert report.passed
    assert names(report.warnings) == {"all_countries_present", "unpaid_share"}
