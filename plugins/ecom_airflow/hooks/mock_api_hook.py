"""Custom hook for the exchange-rate API.

A *hook* is Airflow's abstraction for "how to talk to an external system". Its job is
to turn an Airflow **Connection** (host, port, login, password, extras - stored in the
metadata DB, a secrets backend, or an ``AIRFLOW_CONN_<ID>`` environment variable)
into a ready-to-use client. Operators then use hooks, so credentials never appear in
DAG code and many operators can share one hook.

Here the hook builds an ``FxApiClient`` (plain Python, unit-tested without Airflow).
"""

from __future__ import annotations

from typing import Any

from airflow.hooks.base import BaseHook

from ecom_pipeline.api_client import FxApiClient


class MockApiHook(BaseHook):
    """Build an :class:`FxApiClient` from an Airflow Connection.

    The connection can be defined without touching the UI, e.g.
    ``AIRFLOW_CONN_ECOM_MOCK_API='http://mock-api:8000'`` (URI form) or
    ``AIRFLOW_CONN_ECOM_MOCK_API='{"conn_type": "http", "host": "mock-api", ...}'``.
    """

    conn_name_attr = "mock_api_conn_id"
    default_conn_name = "ecom_mock_api"
    conn_type = "http"
    hook_name = "E-commerce mock FX API"

    def __init__(self, mock_api_conn_id: str = default_conn_name, timeout: float = 10.0) -> None:
        super().__init__()
        self.mock_api_conn_id = mock_api_conn_id
        self.timeout = timeout
        self._client: FxApiClient | None = None

    def base_url(self) -> str:
        conn = self.get_connection(self.mock_api_conn_id)
        scheme = "https" if (conn.conn_type or "").lower() == "https" else "http"
        host = conn.host or "localhost"
        if "://" in host:  # tolerate a full URL stored in the host field
            return host.rstrip("/")
        port = f":{conn.port}" if conn.port else ""
        base_path = (conn.extra_dejson or {}).get("base_path", "")
        return f"{scheme}://{host}{port}{base_path}".rstrip("/")

    def get_conn(self) -> FxApiClient:
        if self._client is None:
            self._client = FxApiClient(self.base_url(), timeout=self.timeout)
        return self._client

    def test_connection(self) -> tuple[bool, str]:
        """Used by the 'Test' button in the Connections UI (when enabled)."""
        try:
            ok = self.get_conn().health()
            return ok, "API healthy" if ok else "API answered but is not healthy"
        except Exception as err:  # noqa: BLE001
            return False, str(err)

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        return {
            "hidden_fields": ["login", "password", "schema"],
            "relabeling": {},
            "placeholders": {"host": "mock-api", "port": "8000"},
        }
