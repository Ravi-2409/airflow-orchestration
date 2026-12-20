"""HTTP client for the exchange-rate API, with an explicit error taxonomy.

The client makes exactly **one** attempt per call. Retrying is the orchestrator's job
(``retries`` + ``retry_exponential_backoff`` on the task). Retrying at two layers
multiplies attempts (3 client retries x 4 task tries = 12 calls) and hides problems.

What the client *does* decide is whether an error is worth retrying:

* ``TransientApiError``  - timeouts, connection errors, HTTP 429 and 5xx. The task
  should fail normally so Airflow retries it with backoff.
* ``PermanentApiError``  - other 4xx or a malformed payload. Retrying cannot help;
  the operator converts it into ``AirflowFailException`` (fail now, no retries).
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass


class ApiError(RuntimeError):
    """Base class for API failures."""


class TransientApiError(ApiError):
    """Worth retrying later (network blip, overload, rate limit)."""


class PermanentApiError(ApiError):
    """Retrying will not help (bad request, contract violation)."""


@dataclass(frozen=True)
class FxApiClient:
    base_url: str
    timeout: float = 10.0

    def _get_json(self, path: str, params: dict[str, str]) -> dict:
        url = f"{self.base_url.rstrip('/')}{path}?{urllib.parse.urlencode(params)}"
        try:
            with urllib.request.urlopen(url, timeout=self.timeout) as resp:  # noqa: S310
                body = resp.read()
        except urllib.error.HTTPError as err:
            if err.code == 429 or err.code >= 500:
                raise TransientApiError(f"HTTP {err.code} from {url}") from err
            raise PermanentApiError(f"HTTP {err.code} from {url}") from err
        except (TimeoutError, urllib.error.URLError, ConnectionError) as err:
            raise TransientApiError(f"cannot reach {url}: {err}") from err
        try:
            return json.loads(body)
        except json.JSONDecodeError as err:
            raise PermanentApiError(f"invalid JSON from {url}") from err

    def health(self) -> bool:
        return self._get_json("/health", {}).get("status") == "ok"

    def get_fx_rates(self, ds: str) -> dict:
        """Return ``{"base": "USD", "date": ds, "rates": {...}}`` for one day."""
        payload = self._get_json("/v1/fx-rates", {"date": ds})
        rates = payload.get("rates")
        if payload.get("date") != ds or payload.get("base") != "USD" or not rates:
            raise PermanentApiError(f"unexpected FX payload for {ds}: {payload!r:.200}")
        if not all(isinstance(v, (int, float)) and v > 0 for v in rates.values()):
            raise PermanentApiError(f"non-positive or non-numeric FX rate for {ds}")
        return payload
