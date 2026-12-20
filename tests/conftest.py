"""Shared fixtures. Every test gets its own temporary data directory."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for extra in (ROOT / "src", ROOT / "plugins"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from ecom_pipeline.config import RuntimeConfig, Settings  # noqa: E402
from ecom_pipeline.mock_data import write_landing_partition  # noqa: E402

DAY = "2026-01-05"


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(data_dir=tmp_path / "data", warehouse_path=tmp_path / "wh" / "test.duckdb")


@pytest.fixture
def config() -> RuntimeConfig:
    return RuntimeConfig()


@pytest.fixture
def landed(settings: Settings) -> str:
    """One day of landing data (orders + payments + fx) for DAY."""
    write_landing_partition(settings.landing_dir, DAY, include_fx=True)
    return DAY
