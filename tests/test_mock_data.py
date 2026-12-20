import csv

from ecom_pipeline.mock_data import (
    COUNTRY_CURRENCY,
    generate_fx_rates,
    generate_orders,
    generate_payments,
    seed_for,
    write_landing_partition,
)


def test_generation_is_deterministic_per_day():
    assert generate_orders("2026-01-03") == generate_orders("2026-01-03")
    assert generate_orders("2026-01-03") != generate_orders("2026-01-04")
    assert generate_fx_rates("2026-01-03") == generate_fx_rates("2026-01-03")
    assert seed_for("2026-01-03", "x") == seed_for("2026-01-03", "x")


def test_payments_reference_existing_orders():
    orders = generate_orders("2026-01-03")
    payments = generate_payments("2026-01-03", orders)
    order_ids = {o["order_id"] for o in orders}
    assert payments
    assert {p["order_id"] for p in payments} <= order_ids


def test_fx_has_every_currency_and_usd_is_one():
    rates = generate_fx_rates("2026-01-03")["rates"]
    assert set(COUNTRY_CURRENCY.values()) <= set(rates)
    assert rates["USD"] == 1.0


def test_data_contains_the_defects_the_pipeline_must_handle():
    orders = generate_orders("2026-01-03")
    ids = [o["order_id"] for o in orders]
    assert len(ids) != len(set(ids)), "expected duplicate order versions"
    assert any(o["customer_id"] == "" for o in orders)
    assert any(o["currency"] == "XXX" for o in orders)


def test_landing_files_and_markers(tmp_path):
    meta = write_landing_partition(tmp_path, "2026-01-03", include_fx=True)
    orders_csv = tmp_path / "orders" / "dt=2026-01-03" / "orders.csv"
    assert (tmp_path / "orders" / "dt=2026-01-03" / "_SUCCESS").exists()
    assert (tmp_path / "payments" / "dt=2026-01-03" / "_SUCCESS").exists()
    assert (tmp_path / "fx_rates" / "dt=2026-01-03" / "rates.json").exists()
    with orders_csv.open() as fh:
        assert sum(1 for _ in csv.DictReader(fh)) == meta["orders"]
    first = orders_csv.read_bytes()
    write_landing_partition(tmp_path, "2026-01-03")
    assert orders_csv.read_bytes() == first, "re-generation must be byte-identical"
