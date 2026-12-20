"""Reporting: daily KPIs plus a simple anomaly detector over the warehouse.

The anomaly rule is deliberately simple and explainable: compare a day's gross revenue
(total and per country) to the trailing average of the previous ``lookback_days``
days and flag moves bigger than ``threshold`` (40% by default). It needs at least
``min_history_days`` of history, otherwise it stays silent instead of crying wolf
during the first days of a backfill.
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import duckdb

from ecom_pipeline.config import RuntimeConfig
from ecom_pipeline.fsutil import atomic_write_text, write_json
from ecom_pipeline.partitions import parse_partition, partition_dir


def daily_kpis(con: duckdb.DuckDBPyConnection, ds: str) -> dict[str, object]:
    """Headline numbers for one day, computed from ``mart.fact_orders``."""
    row = con.execute(
        """
        SELECT count(*)                                                    AS orders,
               count(*) FILTER (WHERE status = 'cancelled')                AS cancelled,
               coalesce(round(sum(amount_usd) FILTER (WHERE status <> 'cancelled'), 2), 0),
               coalesce(round(sum(net_paid_usd), 2), 0),
               count(*) FILTER (WHERE payment_status = 'paid')             AS paid_orders,
               count(DISTINCT customer_id)                                 AS customers
        FROM mart.fact_orders WHERE order_date = CAST(? AS DATE)
        """,
        [ds],
    ).fetchone()
    orders, cancelled, gross, net_paid, paid_orders, customers = row
    active = orders - cancelled
    by_country = con.execute(
        """
        SELECT country, orders, cancelled, gross_usd, net_paid_usd
        FROM mart.agg_daily_country WHERE order_date = CAST(? AS DATE)
        ORDER BY gross_usd DESC, country
        """,
        [ds],
    ).fetchall()
    return {
        "ds": ds,
        "orders": int(orders),
        "cancelled": int(cancelled),
        "customers": int(customers),
        "gross_revenue_usd": float(gross),
        "net_paid_usd": float(net_paid),
        "avg_order_value_usd": round(float(gross) / active, 2) if active else 0.0,
        "paid_rate": round(paid_orders / active, 4) if active else 0.0,
        "by_country": [
            {"country": c, "orders": int(o), "cancelled": int(x), "gross_usd": float(g or 0)}
            for c, o, x, g, _ in by_country
        ],
    }


def detect_anomalies(
    con: duckdb.DuckDBPyConnection, ds: str, config: RuntimeConfig | None = None
) -> list[dict[str, object]]:
    """Flag revenue moves vs the trailing average (total and per country)."""
    cfg = config or RuntimeConfig()
    day = parse_partition(ds)
    start = day - timedelta(days=cfg.lookback_days)
    rows = con.execute(
        """
        WITH daily AS (
            SELECT order_date, country, gross_usd FROM mart.agg_daily_country
            WHERE order_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
            UNION ALL
            SELECT order_date, 'ALL' AS country, sum(gross_usd) FROM mart.agg_daily_country
            WHERE order_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
            GROUP BY order_date
        )
        SELECT country,
               max(gross_usd) FILTER (WHERE order_date = CAST(? AS DATE))  AS today,
               avg(gross_usd) FILTER (WHERE order_date < CAST(? AS DATE))  AS baseline,
               count(*)       FILTER (WHERE order_date < CAST(? AS DATE))  AS history_days
        FROM daily GROUP BY country ORDER BY country
        """,
        [start, day, start, day, day, day, day],
    ).fetchall()
    anomalies: list[dict[str, object]] = []
    for country, today, baseline, history_days in rows:
        if today is None or not baseline or history_days < cfg.min_history_days:
            continue
        change = (today - baseline) / baseline
        if abs(change) > cfg.anomaly_threshold:
            anomalies.append(
                {
                    "ds": ds,
                    "scope": country,
                    "metric": "gross_revenue_usd",
                    "value": round(float(today), 2),
                    "baseline": round(float(baseline), 2),
                    "change_pct": round(change * 100, 1),
                }
            )
    return anomalies


def render_markdown(kpis: dict[str, object], anomalies: list[dict[str, object]]) -> str:
    lines = [
        f"# Daily sales report - {kpis['ds']}",
        "",
        f"- Orders: {kpis['orders']} ({kpis['cancelled']} cancelled)",
        f"- Customers: {kpis['customers']}",
        f"- Gross revenue (USD): {kpis['gross_revenue_usd']:,.2f}",
        f"- Net paid (USD): {kpis['net_paid_usd']:,.2f}",
        f"- Average order value (USD): {kpis['avg_order_value_usd']:,.2f}",
        f"- Paid rate: {float(kpis['paid_rate']):.1%}",
        "",
        "| Country | Orders | Gross USD |",
        "|---|---:|---:|",
    ]
    for row in kpis["by_country"]:  # type: ignore[union-attr]
        lines.append(f"| {row['country']} | {row['orders']} | {row['gross_usd']:,.2f} |")
    lines += ["", "## Anomalies", ""]
    if not anomalies:
        lines.append("None detected.")
    for a in anomalies:
        lines.append(
            f"- {a['scope']}: {a['value']:,.2f} vs baseline {a['baseline']:,.2f} "
            f"({a['change_pct']:+.1f}%)"
        )
    return "\n".join(lines) + "\n"


def write_report(
    reports_dir: Path, kpis: dict[str, object], anomalies: list[dict[str, object]]
) -> dict[str, str]:
    """Write JSON + Markdown for one day (overwrite = idempotent)."""
    out = partition_dir(reports_dir, "daily_sales", str(kpis["ds"]))
    json_path = write_json(out / "kpis.json", {"kpis": kpis, "anomalies": anomalies})
    md_path = atomic_write_text(out / "report.md", render_markdown(kpis, anomalies))
    return {"json": str(json_path), "markdown": str(md_path)}
