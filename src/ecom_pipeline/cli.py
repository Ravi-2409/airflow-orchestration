"""Command-line entry point: ``python -m ecom_pipeline.cli <command> ...``.

A CLI is also how a BashOperator, KubernetesPodOperator or DockerOperator would run
this code in production: the container image ships the package, the operator just
runs a command with the partition date as an argument.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from ecom_pipeline.config import RuntimeConfig, Settings
from ecom_pipeline.mock_data import generate_fx_rates, write_landing_partition
from ecom_pipeline.partitions import dates_between

# The pipeline modules (pandas, DuckDB) are imported inside the commands that need
# them, so `generate` works with the standard library only (e.g. before `make up`).


def _dates(args: argparse.Namespace) -> list[str]:
    return dates_between(args.start, args.end or args.start)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ecom_pipeline", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="write mock upstream exports into landing/")
    gen.add_argument("--start", required=True, help="first day, YYYY-MM-DD")
    gen.add_argument("--end", help="last day (inclusive), default = start")
    gen.add_argument("--with-fx", action="store_true", help="also write FX rate files")

    run = sub.add_parser("run", help="run ingest + report for day(s) without Airflow")
    run.add_argument("--start", required=True)
    run.add_argument("--end")
    run.add_argument("--api-url", help="fetch FX from the mock API instead of in-process")

    rep = sub.add_parser("report", help="(re)build the report for one loaded day")
    rep.add_argument("--date", required=True)

    ret = sub.add_parser("retention", help="delete old landing/staging partitions")
    ret.add_argument("--as-of", required=True, help="logical date of the maintenance run")
    ret.add_argument("--days", type=int, default=30)
    ret.add_argument("--dry-run", action="store_true")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()

    if args.command == "generate":
        for ds in _dates(args):
            print(json.dumps(write_landing_partition(settings.landing_dir, ds, args.with_fx)))
    elif args.command == "run":
        from ecom_pipeline.api_client import FxApiClient
        from ecom_pipeline.pipeline import run_partition

        provider = FxApiClient(args.api_url).get_fx_rates if args.api_url else generate_fx_rates
        for ds in _dates(args):
            result = run_partition(settings, ds, provider, RuntimeConfig())
            ingest, report = result["ingest"], result["report"]
            print(
                f"{ds}: loaded={ingest['rows_loaded']} "  # type: ignore[index]
                f"revenue_usd={report['kpis']['gross_revenue_usd']:,.2f} "  # type: ignore[index]
                f"anomalies={len(report['anomalies'])}"  # type: ignore[arg-type]
            )
    elif args.command == "report":
        from ecom_pipeline.pipeline import report_partition

        print(json.dumps(report_partition(settings, args.date)["kpis"], indent=2))
    elif args.command == "retention":
        from ecom_pipeline.pipeline import apply_retention

        removed = apply_retention(settings, args.as_of, args.days, args.dry_run)
        verb = "would remove" if args.dry_run else "removed"
        print(f"{verb} {len(removed)} partition directories")
        for path in removed:
            print(f"  {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
