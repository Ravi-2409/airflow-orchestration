"""Deterministic generator for the fictional company's upstream data.

"Nimbus Mart" sells online in seven countries. Every night its order system and its
payment provider each export one CSV per day, followed by an empty ``_SUCCESS``
marker file once the export is complete (the same convention Spark and Hadoop use).
Exchange rates come from a small HTTP API (see ``mock_api.py``).

Determinism matters for teaching idempotency: the generator seeds its random number
generator from the *partition date*, so generating 2026-01-03 always produces the
byte-identical files, no matter when or how often you run it. The data is
intentionally a little dirty (duplicates, nulls, bad amounts, unknown currencies,
rows from the wrong day) so that the cleaning and data-quality steps have work to do.
On the 13th of every month most UK orders are missing (a simulated checkout outage),
which the reporting DAG's anomaly detector should catch.
"""

from __future__ import annotations

import csv
import hashlib
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from ecom_pipeline.fsutil import atomic_write_text
from ecom_pipeline.partitions import parse_partition, partition_dir

COUNTRY_CURRENCY: dict[str, str] = {
    "US": "USD",
    "GB": "GBP",
    "DE": "EUR",
    "FR": "EUR",
    "IN": "INR",
    "BR": "BRL",
    "JP": "JPY",
}
COUNTRY_WEIGHTS: dict[str, float] = {
    "US": 0.34,
    "GB": 0.14,
    "DE": 0.14,
    "FR": 0.10,
    "IN": 0.12,
    "BR": 0.08,
    "JP": 0.08,
}
# Units of currency per 1 USD (roughly realistic, for flavour only).
BASE_FX: dict[str, float] = {
    "USD": 1.0,
    "GBP": 0.79,
    "EUR": 0.92,
    "INR": 83.2,
    "BRL": 5.0,
    "JPY": 148.0,
}
ZERO_DECIMAL_CURRENCIES = {"JPY"}
PAYMENT_METHODS = (("card", 0.70), ("paypal", 0.18), ("bank_transfer", 0.12))

ORDER_FIELDS = [
    "order_id",
    "customer_id",
    "country",
    "currency",
    "amount",
    "status",
    "order_ts",
    "updated_at",
]
PAYMENT_FIELDS = ["payment_id", "order_id", "method", "currency", "amount", "status", "paid_ts"]

TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


def seed_for(ds: str, salt: str) -> int:
    """Stable seed from a partition key. ``hash()`` is randomised per process: never
    use it for reproducibility."""
    digest = hashlib.sha256(f"{salt}:{ds}".encode()).hexdigest()
    return int(digest[:12], 16)


def _round_amount(value: float, currency: str) -> float:
    return round(value, 0 if currency in ZERO_DECIMAL_CURRENCIES else 2)


def _weighted(rng: random.Random, pairs: list[tuple[str, float]] | tuple) -> str:
    items, weights = zip(*pairs, strict=True)
    return rng.choices(items, weights=weights, k=1)[0]


def generate_fx_rates(ds: str) -> dict[str, object]:
    """Exchange rates for one day, base USD, with +/-1% deterministic daily noise."""
    rng = random.Random(seed_for(ds, "fx"))
    rates = {
        cur: (1.0 if cur == "USD" else round(base * (1 + rng.uniform(-0.01, 0.01)), 4))
        for cur, base in sorted(BASE_FX.items())
    }
    return {"base": "USD", "date": ds, "rates": rates}


@dataclass(frozen=True)
class DayVolume:
    orders: int


def day_volume(ds: str, rng: random.Random) -> DayVolume:
    """Weekends are busier; volume is roughly 1,300-2,000 orders per day."""
    weekday = parse_partition(ds).weekday()
    factor = 1.2 if weekday >= 5 else 1.0
    return DayVolume(orders=int(rng.randint(1300, 1700) * factor))


def generate_orders(ds: str) -> list[dict[str, str]]:
    """Orders export for one day (with realistic defects)."""
    rng = random.Random(seed_for(ds, "orders"))
    day = datetime.combine(parse_partition(ds), datetime.min.time())
    countries = list(COUNTRY_WEIGHTS.items())
    rows: list[dict[str, str]] = []
    outage_day = parse_partition(ds).day == 13
    for i in range(day_volume(ds, rng).orders):
        country = _weighted(rng, countries)
        if outage_day and country == "GB" and rng.random() < 0.75:
            continue  # simulated UK checkout outage on the 13th: drives an anomaly alert
        currency = COUNTRY_CURRENCY[country]
        usd_value = max(3.0, rng.lognormvariate(3.9, 0.55))  # median ~ $50
        amount = _round_amount(usd_value * BASE_FX[currency], currency)
        order_ts = day + timedelta(seconds=rng.randint(0, 86_399))
        status = _weighted(rng, [("placed", 0.92), ("cancelled", 0.08)])
        row = {
            "order_id": f"O{ds.replace('-', '')}{i:05d}",
            "customer_id": f"C{rng.randint(1, 6000):05d}",
            "country": country,
            "currency": currency,
            "amount": f"{amount}",
            "status": status,
            "order_ts": order_ts.strftime(TS_FMT),
            "updated_at": (order_ts + timedelta(minutes=rng.randint(0, 30))).strftime(TS_FMT),
        }
        # --- injected defects -------------------------------------------------------
        roll = rng.random()
        if roll < 0.008:
            row["customer_id"] = ""  # missing key
        elif roll < 0.013:
            row["amount"] = f"-{amount}"  # negative amount (bug upstream)
        elif roll < 0.016:
            row["currency"] = "XXX"  # unknown currency code
        elif roll < 0.019:
            late = order_ts - timedelta(days=1)  # row belongs to the previous day
            row["order_ts"] = late.strftime(TS_FMT)
        rows.append(row)
        if rng.random() < 0.02:  # same order exported twice: later version wins
            dup = dict(row)
            dup["status"] = "cancelled"
            dup["updated_at"] = (order_ts + timedelta(hours=2)).strftime(TS_FMT)
            rows.append(dup)
    rng.shuffle(rows)
    return rows


def generate_payments(ds: str, orders: list[dict[str, str]]) -> list[dict[str, str]]:
    """Payment events for the day's orders (captures, failures, refunds, missing)."""
    rng = random.Random(seed_for(ds, "payments"))
    latest: dict[str, dict[str, str]] = {}
    for row in sorted(orders, key=lambda r: r["updated_at"]):
        latest[row["order_id"]] = row
    payments: list[dict[str, str]] = []
    seq = 0

    def add(order: dict[str, str], status: str, amount: str, offset_min: int) -> None:
        nonlocal seq
        seq += 1
        ts = datetime.strptime(order["order_ts"], TS_FMT) + timedelta(minutes=offset_min)
        payments.append(
            {
                "payment_id": f"P{ds.replace('-', '')}{seq:06d}",
                "order_id": order["order_id"],
                "method": _weighted(rng, PAYMENT_METHODS),
                "currency": order["currency"],
                "amount": amount,
                "status": status,
                "paid_ts": ts.strftime(TS_FMT),
            }
        )

    for order_id in sorted(latest):
        order = latest[order_id]
        if order["status"] == "cancelled":
            continue
        amount = order["amount"].lstrip("-")
        roll = rng.random()
        if roll < 0.90:
            add(order, "captured", amount, rng.randint(0, 5))
        elif roll < 0.94:
            add(order, "failed", amount, 1)
            add(order, "captured", amount, rng.randint(2, 20))
        elif roll < 0.97:
            continue  # unpaid (e.g. bank transfer not received yet)
        else:
            add(order, "captured", amount, 1)
            add(order, "refunded", amount, rng.randint(60, 600))
    rng.shuffle(payments)
    return payments


def _write_csv(path: Path, fields: list[str], rows: list[dict[str, str]]) -> None:
    from io import StringIO

    buf = StringIO()
    writer = csv.DictWriter(buf, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    atomic_write_text(path, buf.getvalue())


def write_landing_partition(landing_dir: Path, ds: str, include_fx: bool = False) -> dict:
    """Write one day's upstream exports into ``landing/`` like the real systems would.

    The ``_SUCCESS`` marker is written *last*, after the data file is complete. The
    FileSensor in the DAG waits for the marker, never for the data file itself, so it
    can never pick up a half-written file.
    """
    orders = generate_orders(ds)
    payments = generate_payments(ds, orders)
    orders_dir = partition_dir(landing_dir, "orders", ds)
    payments_dir = partition_dir(landing_dir, "payments", ds)
    _write_csv(orders_dir / "orders.csv", ORDER_FIELDS, orders)
    atomic_write_text(orders_dir / "_SUCCESS", "")
    _write_csv(payments_dir / "payments.csv", PAYMENT_FIELDS, payments)
    atomic_write_text(payments_dir / "_SUCCESS", "")
    if include_fx:
        fx_dir = partition_dir(landing_dir, "fx_rates", ds)
        atomic_write_text(fx_dir / "rates.json", json.dumps(generate_fx_rates(ds), indent=2))
    return {"ds": ds, "orders": len(orders), "payments": len(payments)}
