"""Custom operator: fetch one day of FX rates from the API into the landing zone.

Why a custom operator instead of a ``@task``? When the same "call API X for date D and
land the response at path P" pattern is reused by many DAGs and teams, an operator
gives it a name, typed parameters, templated fields, a consistent UI colour and one
place to fix bugs. For one-off logic, ``@task`` is simpler and preferred.

Anatomy of an operator:
* ``template_fields`` - attributes rendered with Jinja right before ``execute``
  (so ``partition_date="{{ data_interval_start | ds }}"`` becomes ``2026-01-03``);
* ``__init__`` - runs at **parse time**, on every DAG-file parse: store arguments
  only, never do I/O here;
* ``execute(context)`` - runs at **run time** on a worker; its return value is pushed
  to XCom (``return_value``), so keep it small.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.models.baseoperator import BaseOperator

from ecom_airflow.hooks.mock_api_hook import MockApiHook
from ecom_pipeline.api_client import PermanentApiError
from ecom_pipeline.extract import write_fx_rates


class FxRatesToLandingOperator(BaseOperator):
    """Download FX rates for ``partition_date`` and write ``landing/fx_rates/dt=.../``."""

    template_fields: Sequence[str] = ("partition_date", "landing_dir")
    ui_color = "#dbeafe"

    def __init__(
        self,
        *,
        partition_date: str,
        landing_dir: str,
        mock_api_conn_id: str = MockApiHook.default_conn_name,
        request_timeout: float = 10.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.partition_date = partition_date
        self.landing_dir = landing_dir
        self.mock_api_conn_id = mock_api_conn_id
        self.request_timeout = request_timeout

    def execute(self, context: Any) -> dict[str, Any]:
        from pathlib import Path

        hook = MockApiHook(self.mock_api_conn_id, timeout=self.request_timeout)
        self.log.info("Fetching FX rates for %s from %s", self.partition_date, hook.base_url())
        try:
            payload = hook.get_conn().get_fx_rates(self.partition_date)
        except PermanentApiError as err:
            # Retrying a 400 or a broken contract will never succeed: fail fast.
            raise AirflowFailException(str(err)) from err
        # TransientApiError propagates unchanged -> normal retry with backoff.
        path = write_fx_rates(Path(self.landing_dir), self.partition_date, payload)
        self.log.info("Wrote %s rates to %s", len(payload["rates"]), path)
        return {"path": str(path), "n_rates": len(payload["rates"])}
