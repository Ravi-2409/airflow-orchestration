"""Warehouse access (DuckDB file) with idempotent, partition-scoped loads.

Idempotent load pattern used here: **delete the partition, insert the partition, in
one transaction**. Running the load for 2026-01-03 once or five times leaves exactly
one copy of that day. Alternatives (``MERGE``/upsert, partition overwrite in
Spark/BigQuery, ``INSERT OVERWRITE``) are discussed in docs/03.

DuckDB allows a single writer process at a time. That is why every DAG task that
opens the warehouse runs in the Airflow pool ``duckdb_warehouse`` with one slot: the
pool turns a database limitation into an explicit, visible scheduling constraint.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pandas as pd

from ecom_pipeline.transform import FACT_COLUMNS

DDL = """
CREATE SCHEMA IF NOT EXISTS mart;
CREATE TABLE IF NOT EXISTS mart.fact_orders (
    order_id        VARCHAR NOT NULL,
    order_date      DATE    NOT NULL,
    order_ts        TIMESTAMP,
    country         VARCHAR NOT NULL,
    customer_id     VARCHAR NOT NULL,
    status          VARCHAR NOT NULL,
    currency        VARCHAR NOT NULL,
    amount_local    DOUBLE,
    fx_rate         DOUBLE,
    amount_usd      DOUBLE,
    net_paid_usd    DOUBLE,
    n_payments      INTEGER,
    payment_status  VARCHAR,
    _run_id         VARCHAR,
    _loaded_at      TIMESTAMP DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS mart.agg_daily_country (
    order_date      DATE    NOT NULL,
    country         VARCHAR NOT NULL,
    orders          BIGINT,
    cancelled       BIGINT,
    gross_usd       DOUBLE,
    net_paid_usd    DOUBLE
);
CREATE TABLE IF NOT EXISTS mart.load_audit (
    order_date      DATE,
    run_id          VARCHAR,
    rows_loaded     BIGINT,
    loaded_at       TIMESTAMP DEFAULT current_timestamp
);
"""


@contextmanager
def connect(path: Path, read_only: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open the warehouse, creating the schema on first use."""
    path = Path(path)
    if read_only and not path.exists():
        raise FileNotFoundError(f"warehouse {path} does not exist yet")
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path), read_only=read_only)
    try:
        if not read_only:
            con.execute(DDL)
        yield con
    finally:
        con.close()


def load_partition(
    con: duckdb.DuckDBPyConnection, facts: pd.DataFrame, ds: str, run_id: str
) -> int:
    """Replace partition ``ds`` of ``mart.fact_orders`` and its daily aggregate.

    Everything happens in a single transaction: readers see either the old partition
    or the new one, never a half-loaded state, and a crash leaves the old data intact.
    """
    frame = facts[FACT_COLUMNS].copy()
    con.register("incoming", frame)
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM mart.fact_orders WHERE order_date = CAST(? AS DATE)", [ds])
        con.execute(
            f"""
            INSERT INTO mart.fact_orders ({", ".join(FACT_COLUMNS)}, _run_id)
            SELECT {", ".join(FACT_COLUMNS)}, ? FROM incoming
            """,
            [run_id],
        )
        con.execute("DELETE FROM mart.agg_daily_country WHERE order_date = CAST(? AS DATE)", [ds])
        con.execute(
            """
            INSERT INTO mart.agg_daily_country
            SELECT order_date, country,
                   count(*)                                             AS orders,
                   count(*) FILTER (WHERE status = 'cancelled')          AS cancelled,
                   coalesce(round(sum(amount_usd) FILTER (WHERE status <> 'cancelled'), 2), 0),
                   coalesce(round(sum(net_paid_usd), 2), 0)
            FROM mart.fact_orders
            WHERE order_date = CAST(? AS DATE)
            GROUP BY ALL
            """,
            [ds],
        )
        rows = con.execute(
            "SELECT count(*) FROM mart.fact_orders WHERE order_date = CAST(? AS DATE)", [ds]
        ).fetchone()[0]
        con.execute(
            "INSERT INTO mart.load_audit (order_date, run_id, rows_loaded) VALUES (?, ?, ?)",
            [ds, run_id, rows],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.unregister("incoming")
    return int(rows)


def partition_row_count(con: duckdb.DuckDBPyConnection, ds: str) -> int:
    return int(
        con.execute(
            "SELECT count(*) FROM mart.fact_orders WHERE order_date = CAST(? AS DATE)", [ds]
        ).fetchone()[0]
    )
