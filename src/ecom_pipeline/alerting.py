"""Alerting: callbacks and a tiny webhook sender (Slack/Teams-compatible JSON).

Airflow calls ``on_failure_callback(context)`` / ``on_retry_callback(context)`` with
the task context dict, and ``sla_miss_callback(dag, task_list, blocking_task_list,
slas, blocking_tis)`` for SLA misses. These functions only *read* plain attributes
from what they receive, so they need no Airflow import and are unit-testable with
fake objects (see ``tests/test_alerting.py``).

Two rules for callbacks:
* **Never raise.** An exception inside a callback is logged and swallowed by Airflow,
  but it can hide the original failure. Catch everything and log.
* **Be fast.** Callbacks run in the worker/scheduler process; use short timeouts.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request
from typing import Any

log = logging.getLogger(__name__)


def _get(obj: Any, name: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def build_failure_message(context: dict[str, Any], event: str = "failed") -> str:
    """Human-readable one-paragraph alert from an Airflow task context."""
    ti = context.get("task_instance") or context.get("ti")
    dag_id = _get(ti, "dag_id") or _get(context.get("dag"), "dag_id", "?")
    task_id = _get(ti, "task_id", "?")
    map_index = _get(ti, "map_index", -1)
    if map_index is not None and map_index >= 0:
        task_id = f"{task_id}[{map_index}]"
    interval = context.get("data_interval_start")
    partition = interval.strftime("%Y-%m-%d") if hasattr(interval, "strftime") else "?"
    exc = context.get("exception")
    lines = [
        f":red_circle: Task {event}: {dag_id}.{task_id}",
        f"partition={partition} run_id={context.get('run_id', '?')} "
        f"try={_get(ti, 'try_number', '?')}",
    ]
    if exc is not None:
        lines.append(f"error: {type(exc).__name__}: {str(exc)[:300]}")
    log_url = _get(ti, "log_url")
    if log_url:
        lines.append(f"logs: {log_url}")
    return "\n".join(lines)


def send_alert(text: str, webhook_url: str | None = None, timeout: float = 5.0) -> bool:
    """POST ``{"text": ...}`` to a webhook. Returns True if delivered. Never raises."""
    url = webhook_url if webhook_url is not None else os.environ.get("ECOM_ALERT_WEBHOOK_URL", "")
    if not url or "changeme" in url:
        log.warning("ALERT (no webhook configured):\n%s", text)
        return False
    if not url.startswith(("https://", "http://")):
        log.error("refusing to post alert to non-HTTP URL")
        return False
    try:
        req = urllib.request.Request(  # noqa: S310 - scheme checked above
            url,
            data=json.dumps({"text": text}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            return 200 <= resp.status < 300
    except Exception:  # noqa: BLE001 - callbacks must never raise
        log.exception("failed to deliver alert")
        return False


def task_failure_callback(context: dict[str, Any]) -> None:
    send_alert(build_failure_message(context, "failed"))


def task_retry_callback(context: dict[str, Any]) -> None:
    # Retries are expected noise; log only. Page humans on final failure instead.
    log.info(build_failure_message(context, "up for retry"))


def dag_failure_callback(context: dict[str, Any]) -> None:
    dag_run = context.get("dag_run")
    reason = context.get("reason", "one or more tasks failed")
    send_alert(
        f":rotating_light: DAG run failed: {_get(dag_run, 'dag_id', '?')} "
        f"run_id={_get(dag_run, 'run_id', '?')} reason={reason}"
    )


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:  # noqa: ANN001
    """Airflow 2.x SLA-miss hook (removed in Airflow 3; see docs/06)."""
    missed = ", ".join(sorted({_get(s, "task_id", "?") for s in (slas or [])}))
    blockers = ", ".join(sorted({_get(t, "task_id", "?") for t in (blocking_tis or [])}))
    send_alert(
        f":hourglass: SLA missed in {_get(dag, 'dag_id', '?')}: tasks [{missed}]"
        + (f" blocked by [{blockers}]" if blockers else "")
    )


def format_anomaly_alert(anomalies: list[dict[str, Any]]) -> str:
    lines = [":chart_with_downwards_trend: Revenue anomalies detected"]
    for a in anomalies:
        lines.append(
            f"- {a['ds']} {a['scope']}: {a['value']:,.2f} USD vs baseline "
            f"{a['baseline']:,.2f} ({a['change_pct']:+.1f}%)"
        )
    return "\n".join(lines)
