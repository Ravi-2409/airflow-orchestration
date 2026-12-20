"""Data-quality gate (the "audit" in write-audit-publish).

The pipeline writes a partition to *staging*, audits it here, and only publishes it to
the warehouse when every ``error`` check passes. ``warn`` checks are reported but do
not block. In the DAG the gate raises ``AirflowFailException`` on errors: bad data
does not get better by retrying, so the task must fail immediately and alert.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field

import pandas as pd

from ecom_pipeline.config import RuntimeConfig

ERROR = "error"
WARN = "warn"


class DataQualityError(RuntimeError):
    """Raised when at least one blocking check fails."""


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: str
    passed: bool
    details: str


@dataclass
class QualityReport:
    ds: str
    results: list[CheckResult] = field(default_factory=list)

    @property
    def errors(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed and r.severity == ERROR]

    @property
    def warnings(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed and r.severity == WARN]

    @property
    def passed(self) -> bool:
        return not self.errors

    def to_dict(self) -> dict[str, object]:
        """Compact, JSON-serialisable summary: safe to return to XCom."""
        return {
            "ds": self.ds,
            "passed": self.passed,
            "n_checks": len(self.results),
            "errors": [asdict(r) for r in self.errors],
            "warnings": [asdict(r) for r in self.warnings],
        }

    def raise_for_errors(self) -> None:
        if self.errors:
            lines = "; ".join(f"{r.name}: {r.details}" for r in self.errors)
            raise DataQualityError(f"data quality failed for {self.ds}: {lines}")


def _check(name: str, severity: str, passed: bool, details: str) -> CheckResult:
    return CheckResult(name=name, severity=severity, passed=bool(passed), details=details)


def run_quality_checks(
    facts: pd.DataFrame,
    rejected: pd.DataFrame,
    ds: str,
    expected_countries: list[str] | None = None,
    config: RuntimeConfig | None = None,
) -> QualityReport:
    """Run all checks for one partition and return a report (never raises)."""
    cfg = config or RuntimeConfig()
    n, n_rej = len(facts), len(rejected)
    report = QualityReport(ds=ds)
    add = report.results.append

    add(_check("min_row_count", ERROR, n >= cfg.min_rows, f"{n} rows (min {cfg.min_rows})"))
    if n == 0:
        return report

    dupes = int(facts["order_id"].duplicated().sum())
    add(_check("unique_order_id", ERROR, dupes == 0, f"{dupes} duplicate order_id"))

    key_cols = ["order_id", "customer_id", "country", "amount_usd", "fx_rate"]
    nulls = {c: int(facts[c].isna().sum()) for c in key_cols}
    add(_check("not_null_keys", ERROR, sum(nulls.values()) == 0, f"nulls per column {nulls}"))

    negative = int((facts["amount_usd"] < 0).sum())
    add(_check("non_negative_amount", ERROR, negative == 0, f"{negative} negative amounts"))

    wrong_day = int((facts["order_date"].astype(str) != ds).sum())
    add(_check("partition_match", ERROR, wrong_day == 0, f"{wrong_day} rows outside {ds}"))

    ratio = n_rej / (n + n_rej)
    add(
        _check(
            "reject_ratio",
            ERROR,
            ratio <= cfg.max_reject_ratio,
            f"{ratio:.2%} rejected (max {cfg.max_reject_ratio:.0%})",
        )
    )

    if expected_countries is not None:
        missing = sorted(set(expected_countries) - set(facts["country"].astype(str)))
        add(_check("all_countries_present", WARN, not missing, f"missing countries {missing}"))

    placed = facts[facts["status"] == "placed"]
    if len(placed):
        unpaid = float((placed["payment_status"] == "unpaid").mean())
        add(_check("unpaid_share", WARN, unpaid <= 0.10, f"{unpaid:.1%} of placed unpaid"))

    return report
