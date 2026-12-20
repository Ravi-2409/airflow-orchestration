"""Fixtures for tests that need a real Airflow install (CI job `dag-integrity`).

``pytest.importorskip`` turns a missing Airflow into a *skip*, so the same test suite
runs on a laptop without Airflow and in CI with it.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

pytest.importorskip("airflow", reason="Airflow not installed; run in CI or the container")

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"

# Environment the DAG files expect (normally set by docker-compose.yml).
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
os.environ.setdefault(
    "AIRFLOW_CONN_FS_ECOM_LANDING", '{"conn_type": "fs", "extra": {"path": "/tmp"}}'
)
os.environ.setdefault("AIRFLOW_VAR_ECOM_CONFIG", '{"max_reject_ratio": 0.05}')


@pytest.fixture(scope="session")
def dagbag():
    from airflow.models import DagBag

    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
