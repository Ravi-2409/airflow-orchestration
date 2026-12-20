#!/usr/bin/env python3
"""Run the full pipeline (ingest + report) for a date range WITHOUT Airflow.

    python scripts/run_local.py --start 2026-01-01 --end 2026-01-14
    python scripts/run_local.py --start 2026-01-03 --api-url http://localhost:8000

Useful to understand the logic, and to compare with what the DAGs add on top.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ecom_pipeline.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main(["run", *sys.argv[1:]]))
