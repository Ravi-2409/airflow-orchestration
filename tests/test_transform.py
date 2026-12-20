import pandas as pd
import pytest

from ecom_pipeline.transform import (
    FACT_COLUMNS,
    MissingFxRateError,
    aggregate_payments,
    build_fact_orders,
    clean_orders,
    convert_to_usd,
    dedupe_latest,
)

DS = "2026-01-05"
RATES = {"USD": 1.0, "EUR": 0.9, "GBP": 0.8, "JPY": 150.0}


def order(oid, **overrides):
    row = {
        "order_id": oid,
        "customer_id": "C00001",
        "country": "DE",
        "currency": "EUR",
        "amount": "90.00",
        "status": "placed",
        "order_ts": f"{DS}T10:00:00Z",
        "updated_at": f"{DS}T10:05:00Z",
    }
    row.update(overrides)
    return row


def frame(rows):
    return pd.DataFrame(rows, dtype="string")


def test_dedupe_keeps_latest_version():
    df = pd.DataFrame({"k": ["a", "a", "b"], "ts": [1, 3, 2], "v": ["old", "new", "only"]})
    out = dedupe_latest(df, "k", "ts")
    assert out.set_index("k")["v"].to_dict() == {"a": "new", "b": "only"}


def test_clean_orders_quarantines_each_defect_with_a_reason():
    rows = [
        order("O1"),
        order("O2", customer_id=None),
        order("O3", amount="-5"),
        order("O4", amount="abc"),
        order("O5", currency="XXX"),
        order("O6", country="US", currency="EUR"),  # currency does not match country
        order("O7", order_ts="2026-01-04T23:59:00Z"),  # previous day
        order("O8", order_ts="not-a-date"),
        order("O9", status="teleported"),
    ]
    result = clean_orders(frame(rows), DS)
    reasons = result.rejected.set_index("order_id")["reject_reason"].to_dict()
    assert list(result.valid["order_id"]) == ["O1"]
    assert reasons == {
        "O2": "missing_customer_id",
        "O3": "invalid_amount",
        "O4": "invalid_amount",
        "O5": "unknown_currency",
        "O6": "unknown_currency",
        "O7": "out_of_partition",
        "O8": "invalid_timestamp",
        "O9": "invalid_status",
    }


def test_clean_orders_last_writer_wins_on_duplicates():
    rows = [
        order("O1", status="placed", updated_at=f"{DS}T10:05:00Z"),
        order("O1", status="cancelled", updated_at=f"{DS}T12:00:00Z"),
    ]
    result = clean_orders(frame(rows), DS)
    assert len(result.valid) == 1
    assert result.valid.loc[0, "status"] == "cancelled"
    assert result.valid.loc[0, "order_date"] == DS


def test_clean_orders_normalises_case_and_whitespace():
    result = clean_orders(frame([order("O1", country=" de ", currency="eur", status="PLACED")]), DS)
    assert result.valid.loc[0, ["country", "currency", "status"]].tolist() == [
        "DE",
        "EUR",
        "placed",
    ]


def test_aggregate_payments_nets_refunds_and_ignores_failures():
    raw = frame(
        [
            {"payment_id": "P1", "order_id": "O1", "status": "failed", "amount": "90"},
            {"payment_id": "P2", "order_id": "O1", "status": "captured", "amount": "90"},
            {"payment_id": "P2", "order_id": "O1", "status": "captured", "amount": "90"},  # dup
            {"payment_id": "P3", "order_id": "O2", "status": "captured", "amount": "50"},
            {"payment_id": "P4", "order_id": "O2", "status": "refunded", "amount": "50"},
        ]
    )
    agg = aggregate_payments(raw).set_index("order_id")
    assert agg.loc["O1", "net_paid_local"] == 90
    assert agg.loc["O1", "n_payments"] == 2
    assert agg.loc["O2", "net_paid_local"] == 0
    assert agg.loc["O2", "refunded"] == 50


def test_convert_to_usd_and_missing_rate_fails_loudly():
    df = pd.DataFrame({"currency": ["EUR", "JPY"], "amount_local": [90.0, 1500.0]})
    out = convert_to_usd(df, RATES)
    assert out["amount_usd"].tolist() == [100.0, 10.0]
    with pytest.raises(MissingFxRateError):
        convert_to_usd(pd.DataFrame({"currency": ["BRL"], "amount_local": [1.0]}), RATES)


def test_build_fact_orders_payment_status():
    rows = [
        order("O1"),  # paid
        order("O2"),  # partial
        order("O3"),  # unpaid
        order("O4"),  # refunded
        order("O5", status="cancelled"),
    ]
    clean = clean_orders(frame(rows), DS).valid
    payments = frame(
        [
            {"payment_id": "P1", "order_id": "O1", "status": "captured", "amount": "90"},
            {"payment_id": "P2", "order_id": "O2", "status": "captured", "amount": "40"},
            {"payment_id": "P3", "order_id": "O4", "status": "captured", "amount": "90"},
            {"payment_id": "P4", "order_id": "O4", "status": "refunded", "amount": "90"},
        ]
    )
    fact = build_fact_orders(clean, aggregate_payments(payments), RATES)
    assert list(fact.columns) == FACT_COLUMNS
    status = fact.set_index("order_id")["payment_status"].to_dict()
    assert status == {
        "O1": "paid",
        "O2": "partial",
        "O3": "unpaid",
        "O4": "refunded",
        "O5": "not_applicable",
    }
    assert fact.set_index("order_id").loc["O1", "amount_usd"] == 100.0
    assert fact["order_id"].is_monotonic_increasing  # deterministic order


def test_build_fact_orders_is_deterministic_regardless_of_input_order():
    rows = [order(f"O{i}") for i in range(20)]
    a = build_fact_orders(clean_orders(frame(rows), DS).valid, aggregate_payments(frame([])), RATES)
    b = build_fact_orders(
        clean_orders(frame(rows[::-1]), DS).valid, aggregate_payments(frame([])), RATES
    )
    pd.testing.assert_frame_equal(a, b)
