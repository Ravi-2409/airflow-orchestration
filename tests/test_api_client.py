"""The HTTP client against the real mock server, started in a background thread."""

import threading

import pytest

from ecom_pipeline.api_client import FxApiClient, PermanentApiError, TransientApiError
from ecom_pipeline.mock_api import make_server


@pytest.fixture
def server_url():
    def start(failure_rate=0.0):
        server = make_server("127.0.0.1", 0, failure_rate)  # port 0 = any free port
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        servers.append(server)
        return f"http://127.0.0.1:{server.server_address[1]}"

    servers = []
    yield start
    for s in servers:
        s.shutdown()
        s.server_close()


def test_fetch_rates(server_url):
    client = FxApiClient(server_url(), timeout=5)
    assert client.health()
    payload = client.get_fx_rates("2026-01-05")
    assert payload["date"] == "2026-01-05"
    assert payload["rates"]["USD"] == 1.0


def test_5xx_is_transient(server_url):
    client = FxApiClient(server_url(failure_rate=1.0), timeout=5)
    with pytest.raises(TransientApiError):
        client.get_fx_rates("2026-01-05")


def test_4xx_is_permanent(server_url):
    client = FxApiClient(server_url(), timeout=5)
    with pytest.raises(PermanentApiError):
        client.get_fx_rates("not-a-date")


def test_unreachable_host_is_transient():
    client = FxApiClient("http://127.0.0.1:9", timeout=0.5)
    with pytest.raises(TransientApiError):
        client.get_fx_rates("2026-01-05")
