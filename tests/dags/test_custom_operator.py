"""Unit tests for the custom hook and operator, with a real HTTP server and an
Airflow Connection supplied through an environment variable (no metadata DB)."""

from __future__ import annotations

import json
import threading

import pytest

pytest.importorskip("airflow")

from airflow.sdk.exceptions import AirflowFailException  # noqa: E402

from ecom_pipeline.mock_api import make_server  # noqa: E402


@pytest.fixture
def api(monkeypatch):
    server = make_server("127.0.0.1", 0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("AIRFLOW_CONN_TEST_FX_API", f"http://127.0.0.1:{server.server_address[1]}")
    yield "test_fx_api"
    server.shutdown()
    server.server_close()


def test_hook_builds_client_from_connection(api):
    from ecom_airflow.hooks.mock_api_hook import MockApiHook

    hook = MockApiHook(api)
    assert hook.base_url().startswith("http://127.0.0.1:")
    assert hook.test_connection()[0] is True


def test_operator_lands_rates_and_returns_small_xcom(api, tmp_path):
    from ecom_airflow.operators.fx_rates_operator import FxRatesToLandingOperator

    op = FxRatesToLandingOperator(
        task_id="fetch",
        partition_date="2026-01-05",
        landing_dir=str(tmp_path),
        mock_api_conn_id=api,
    )
    result = op.execute(context={})
    assert result["n_rates"] >= 6
    payload = json.loads((tmp_path / "fx_rates" / "dt=2026-01-05" / "rates.json").read_text())
    assert payload["base"] == "USD"


def test_operator_fails_fast_on_permanent_errors(api, tmp_path):
    from ecom_airflow.operators.fx_rates_operator import FxRatesToLandingOperator

    op = FxRatesToLandingOperator(
        task_id="fetch_bad",
        partition_date="not-a-date",
        landing_dir=str(tmp_path),
        mock_api_conn_id=api,
    )
    with pytest.raises(AirflowFailException):
        op.execute(context={})


def test_template_fields_are_declared():
    from ecom_airflow.operators.fx_rates_operator import FxRatesToLandingOperator

    assert set(FxRatesToLandingOperator.template_fields) == {"partition_date", "landing_dir"}
