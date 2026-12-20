#!/usr/bin/env python3
"""Generate deterministic mock upstream exports into ``$ECOM_DATA_DIR/landing``.

Examples:
    python scripts/generate_data.py --start 2026-01-01 --end 2026-01-14
    python scripts/generate_data.py --start 2026-01-15            # one more day

Each day gets ``orders/dt=<day>/orders.csv`` and ``payments/dt=<day>/payments.csv``
plus ``_SUCCESS`` markers (what the DAG's FileSensors wait for). Re-running for the
same day rewrites byte-identical files: the RNG is seeded from the date.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ecom_pipeline.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main(["generate", *sys.argv[1:]]))
