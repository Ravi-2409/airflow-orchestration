"""Small, safe file IO helpers.

Two rules make file outputs idempotent and crash-safe:

1. **Atomic writes**: write to a temporary file in the same directory, then
   ``os.replace`` it onto the final name. A reader (or a retry) never sees a
   half-written file, because rename within one filesystem is atomic on POSIX.
2. **Overwrite, never append**: a partition file is fully re-created on every run,
   so running the same task twice gives the same result.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pandas as pd

from ecom_pipeline.fsutil import atomic_write_text, read_json, write_json

__all__ = [
    "atomic_write_text",
    "read_csv_as_strings",
    "read_json",
    "read_parquet",
    "write_json",
    "write_parquet",
]


def write_parquet(df: pd.DataFrame, path: Path) -> Path:
    """Atomically write a DataFrame to Parquet using DuckDB (no pyarrow needed)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    con = duckdb.connect()
    try:
        con.register("frame", df)
        con.execute(f"COPY frame TO '{tmp.as_posix()}' (FORMAT PARQUET)")
    finally:
        con.close()
    os.replace(tmp, path)
    return path


def read_parquet(paths: Path | list[Path]) -> pd.DataFrame:
    """Read one or many Parquet files into a single DataFrame."""
    items = [paths] if isinstance(paths, (str, Path)) else list(paths)
    if not items:
        return pd.DataFrame()
    files = ", ".join(f"'{Path(p).as_posix()}'" for p in items)
    con = duckdb.connect()
    try:
        return con.execute(f"SELECT * FROM read_parquet([{files}])").df()
    finally:
        con.close()


def read_csv_as_strings(path: Path) -> pd.DataFrame:
    """Read a landing CSV keeping every column as text (bronze = no interpretation).

    Empty cells become NA. Type casting happens later, in ``transform``, where
    failures can be routed to a quarantine table instead of crashing the read.
    """
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
