"""A tiny exchange-rate HTTP API (standard library only) to fetch from in the DAG.

Run it with ``python -m ecom_pipeline.mock_api --port 8000`` (Docker Compose does this
in the ``mock-api`` service). Set ``MOCK_API_FAILURE_RATE=0.3`` to make 30% of
requests fail with HTTP 503 and watch Airflow's retries with exponential backoff.

Endpoints:
    GET /health                       -> {"status": "ok"}
    GET /v1/fx-rates?date=YYYY-MM-DD  -> {"base": "USD", "date": ..., "rates": {...}}
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from ecom_pipeline.mock_data import generate_fx_rates
from ecom_pipeline.partitions import to_partition

log = logging.getLogger("mock_api")


def make_handler(failure_rate: float = 0.0, seed: int | None = None):
    rng = random.Random(seed)

    class Handler(BaseHTTPRequestHandler):
        server_version = "MockFxApi/1.0"

        def _send(self, status: int, payload: dict) -> None:
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802 - http.server API
            url = urlparse(self.path)
            if url.path == "/health":
                return self._send(200, {"status": "ok"})
            if url.path != "/v1/fx-rates":
                return self._send(404, {"error": "not found"})
            if failure_rate and rng.random() < failure_rate:
                return self._send(503, {"error": "temporarily unavailable"})
            raw = parse_qs(url.query).get("date", [""])[0]
            try:
                ds = to_partition(raw)
            except ValueError:
                return self._send(400, {"error": f"invalid date {raw!r}"})
            return self._send(200, generate_fx_rates(ds))

        def log_message(self, fmt: str, *args) -> None:  # quieter logs
            log.info("%s - %s", self.address_string(), fmt % args)

    return Handler


def make_server(host: str = "127.0.0.1", port: int = 8000, failure_rate: float = 0.0):
    return ThreadingHTTPServer((host, port), make_handler(failure_rate))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Mock FX rates API")
    parser.add_argument("--host", default="0.0.0.0")  # noqa: S104 - container service
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--failure-rate",
        type=float,
        default=float(os.environ.get("MOCK_API_FAILURE_RATE", "0")),
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    server = make_server(args.host, args.port, args.failure_rate)
    log.info("mock FX API on %s:%s (failure_rate=%s)", args.host, args.port, args.failure_rate)
    server.serve_forever()


if __name__ == "__main__":
    main()
