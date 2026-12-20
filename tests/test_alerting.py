from datetime import datetime, timezone
from types import SimpleNamespace

from ecom_pipeline import alerting
from ecom_pipeline.config import RuntimeConfig, Settings


def fake_context(map_index=-1):
    ti = SimpleNamespace(
        dag_id="ecom_daily_ingest",
        task_id="transform.transform_country",
        map_index=map_index,
        try_number=3,
        log_url="http://localhost:8080/log?x=1",
    )
    return {
        "task_instance": ti,
        "run_id": "scheduled__2026-01-05T00:00:00+00:00",
        "data_interval_start": datetime(2026, 1, 5, tzinfo=timezone.utc),
        "exception": ValueError("boom"),
    }


def test_failure_message_has_everything_on_call_needs():
    msg = alerting.build_failure_message(fake_context(map_index=2))
    assert "ecom_daily_ingest.transform.transform_country[2]" in msg
    assert "partition=2026-01-05" in msg
    assert "try=3" in msg
    assert "ValueError: boom" in msg
    assert "logs: http://localhost:8080" in msg


def test_send_alert_without_webhook_only_logs(caplog):
    assert alerting.send_alert("hello", webhook_url="") is False
    assert "hello" in caplog.text


def test_send_alert_never_raises_on_bad_endpoint():
    assert alerting.send_alert("x", webhook_url="http://127.0.0.1:9/hook", timeout=0.5) is False


def test_callbacks_tolerate_partial_context(monkeypatch):
    sent = []
    monkeypatch.setattr(alerting, "send_alert", lambda text, *a, **k: sent.append(text))
    alerting.task_failure_callback({})
    alerting.dag_failure_callback({"dag_run": SimpleNamespace(dag_id="d", run_id="r")})
    alerting.sla_miss_callback(
        SimpleNamespace(dag_id="d"),
        "",
        "",
        [SimpleNamespace(task_id="load")],
        [SimpleNamespace(task_id="wait_for_orders")],
    )
    assert len(sent) == 3
    assert "blocked by [wait_for_orders]" in sent[2]


def test_anomaly_alert_format():
    text = alerting.format_anomaly_alert(
        [{"ds": "2026-01-13", "scope": "GB", "value": 10.0, "baseline": 40.0, "change_pct": -75.0}]
    )
    assert "GB" in text and "-75.0%" in text


def test_settings_and_runtime_config_from_env_and_mapping(tmp_path):
    s = Settings.from_env({"ECOM_DATA_DIR": str(tmp_path)})
    assert s.warehouse_path == tmp_path / "warehouse" / "ecom.duckdb"
    assert s.landing_dir == tmp_path / "landing"
    cfg = RuntimeConfig.from_mapping({"max_reject_ratio": 0.1, "unknown": 1})
    assert cfg.max_reject_ratio == 0.1
    assert cfg.extra == {"unknown": 1}
