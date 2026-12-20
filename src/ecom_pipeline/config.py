"""Runtime settings, resolved from environment variables.

Reading environment variables is cheap and side-effect free, so it is safe to do at
DAG-parse time. Anything that needs the network or the Airflow metadata DB (for
example ``Variable.get``) must only happen *inside* a task.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Filesystem layout and endpoints used by every pipeline step."""

    data_dir: Path
    warehouse_path: Path
    mock_api_url: str = "http://localhost:8000"
    alert_webhook_url: str = ""

    @property
    def landing_dir(self) -> Path:
        """Raw files exactly as delivered by upstream systems (bronze)."""
        return self.data_dir / "landing"

    @property
    def staging_dir(self) -> Path:
        """Typed / cleaned intermediate parquet files (silver)."""
        return self.data_dir / "staging"

    @property
    def reports_dir(self) -> Path:
        """Human-readable daily reports produced by the reporting DAG."""
        return self.data_dir / "reports"

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Settings:
        env = dict(os.environ if env is None else env)
        data_dir = Path(env.get("ECOM_DATA_DIR", "data")).expanduser()
        warehouse = env.get("ECOM_WAREHOUSE_PATH") or str(data_dir / "warehouse" / "ecom.duckdb")
        return cls(
            data_dir=data_dir,
            warehouse_path=Path(warehouse).expanduser(),
            mock_api_url=env.get("ECOM_MOCK_API_URL", "http://localhost:8000"),
            alert_webhook_url=env.get("ECOM_ALERT_WEBHOOK_URL", ""),
        )


@dataclass(frozen=True)
class RuntimeConfig:
    """Tunable thresholds. In Airflow they come from the ``ecom_config`` Variable."""

    max_reject_ratio: float = 0.05
    min_rows: int = 1
    anomaly_threshold: float = 0.40
    lookback_days: int = 7
    min_history_days: int = 3
    retention_days: int = 30
    extra: dict[str, object] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, raw: dict[str, object] | None) -> RuntimeConfig:
        """Build from a (possibly partial) dict, ignoring unknown keys into ``extra``."""
        raw = dict(raw or {})
        known = {f for f in cls.__dataclass_fields__ if f != "extra"}
        kwargs = {k: raw.pop(k) for k in list(raw) if k in known}
        return cls(**kwargs, extra=raw)  # type: ignore[arg-type]
