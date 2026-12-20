import pandas as pd

from ecom_pipeline import warehouse
from ecom_pipeline.transform import FACT_COLUMNS


def make_facts(ds, n, amount=10.0):
    return pd.DataFrame(
        {
            "order_id": [f"O{ds}-{i}" for i in range(n)],
            "order_date": [ds] * n,
            "order_ts": pd.to_datetime([f"{ds} 10:00:00"] * n),
            "country": ["DE"] * n,
            "customer_id": ["C1"] * n,
            "status": ["placed"] * n,
            "currency": ["EUR"] * n,
            "amount_local": [amount] * n,
            "fx_rate": [1.0] * n,
            "amount_usd": [amount] * n,
            "net_paid_usd": [amount] * n,
            "n_payments": [1] * n,
            "payment_status": ["paid"] * n,
        }
    )[FACT_COLUMNS]


def test_load_is_idempotent(tmp_path):
    path = tmp_path / "wh.duckdb"
    with warehouse.connect(path) as con:
        for _ in range(3):  # simulate retries / re-runs of the same partition
            warehouse.load_partition(con, make_facts("2026-01-05", 5), "2026-01-05", "run-1")
        assert warehouse.partition_row_count(con, "2026-01-05") == 5
        assert con.execute("SELECT count(*) FROM mart.load_audit").fetchone()[0] == 3


def test_reload_replaces_only_its_own_partition(tmp_path):
    path = tmp_path / "wh.duckdb"
    with warehouse.connect(path) as con:
        warehouse.load_partition(con, make_facts("2026-01-04", 4), "2026-01-04", "r1")
        warehouse.load_partition(con, make_facts("2026-01-05", 5), "2026-01-05", "r1")
        warehouse.load_partition(con, make_facts("2026-01-05", 2, 99.0), "2026-01-05", "r2")
        assert warehouse.partition_row_count(con, "2026-01-04") == 4
        assert warehouse.partition_row_count(con, "2026-01-05") == 2
        gross = con.execute(
            "SELECT gross_usd FROM mart.agg_daily_country WHERE order_date = '2026-01-05'"
        ).fetchone()[0]
        assert gross == 198.0


def test_failed_load_rolls_back_and_keeps_old_data(tmp_path):
    path = tmp_path / "wh.duckdb"
    with warehouse.connect(path) as con:
        warehouse.load_partition(con, make_facts("2026-01-05", 5), "2026-01-05", "r1")
        bad = make_facts("2026-01-05", 3)
        bad["customer_id"] = None  # violates NOT NULL -> INSERT fails mid-transaction
        try:
            warehouse.load_partition(con, bad, "2026-01-05", "r2")
        except Exception:  # noqa: BLE001
            pass
        else:  # pragma: no cover
            raise AssertionError("expected the load to fail")
        assert warehouse.partition_row_count(con, "2026-01-05") == 5
