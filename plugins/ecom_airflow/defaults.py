"""Shared ``default_args`` and helpers for every DAG in this repo.

``default_args`` are applied to every *task* of a DAG (not to the DAG itself), unless
a task overrides a key. Centralising them means every DAG gets retries, timeouts and
alerting for free and code review can check one file.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from ecom_pipeline.alerting import task_failure_callback, task_retry_callback
from ecom_pipeline.config import RuntimeConfig, Settings

OWNER = "data-platform"
WAREHOUSE_POOL = "duckdb_warehouse"  # 1 slot: DuckDB allows a single writer process
API_POOL = "mock_api"  # 2 slots: be polite to the upstream API

DEFAULT_ARGS: dict[str, Any] = {
    "owner": OWNER,
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,  # multiplier: ~1m, 2m, 4m ... with jitter
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),  # a hung task must not block forever
    "on_failure_callback": task_failure_callback,
    "on_retry_callback": task_retry_callback,
    "email_on_failure": False,
    "email_on_retry": False,
}

# Reading env vars at parse time is fine: cheap, no network, no metadata DB.
SETTINGS = Settings.from_env()

# Jinja expression for the partition key. ``data_interval_start`` is the start of the
# period the run is responsible for; the ``ds`` filter formats it as YYYY-MM-DD.
PARTITION_TEMPLATE = "{{ data_interval_start | ds }}"


def runtime_config() -> RuntimeConfig:
    """Load thresholds from the ``ecom_config`` Variable. Call ONLY inside a task.

    ``Variable.get`` queries the secrets backends and the metadata DB. At module top
    level it would run on every DAG-file parse (every 30s per file by default) and
    hammer the database. Locally the Variable comes from ``AIRFLOW_VAR_ECOM_CONFIG``.
    """
    from airflow.sdk import Variable

    raw = Variable.get("ecom_config", default={}, deserialize_json=True)
    return RuntimeConfig.from_mapping(raw)
