# 06 - Reliability: Retries, Timeouts, SLAs, Callbacks, Pools and Data Quality

> Reading time: ~25 minutes. Code references: `plugins/ecom_airflow/defaults.py`,
> `src/ecom_pipeline/alerting.py`, `src/ecom_pipeline/api_client.py`,
> `src/ecom_pipeline/quality.py`, `dags/ecom_daily_ingest.py`.

A pipeline is reliable when failures are **expected, bounded, visible and
recoverable**. This doc maps each of those words to an Airflow feature used in the
repo.

## 1. Classify failures first

Every reliability decision starts with: *will trying again help?*

| Failure | Example | Retry helps? | Repo response |
|---|---|---|---|
| Transient infra | HTTP 503, timeout, DB deadlock | Yes | Retries + backoff |
| Late upstream | File not there yet | Yes, by waiting | Sensor (reschedule) |
| Overload | HTTP 429, warehouse queue full | Yes, slower | Backoff + pool |
| Bad input data | 20% rows rejected | No | DQ gate fails fast |
| Contract break | Column renamed, HTTP 400 | No | `AirflowFailException` |
| Bug in code | KeyError | No | Fail, alert, fix, clear |
| Hung process | Socket never returns | Yes, after kill | `execution_timeout` |

The client in `src/ecom_pipeline/api_client.py` encodes this taxonomy as
`TransientApiError` vs `PermanentApiError`, and the custom operator converts
permanent errors into `AirflowFailException` (fail now, skip remaining retries).
The quality gate does the same for data problems.

## 2. Retries and exponential backoff

`plugins/ecom_airflow/defaults.py`:

```python
DEFAULT_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": task_failure_callback,
    "on_retry_callback": task_retry_callback,
}
```

With exponential backoff Airflow roughly doubles the wait at each try and adds
deterministic jitter (derived from a hash of the task instance), capped by
`max_retry_delay`:

```
 try 1 fails -> wait ~1-2 min
 try 2 fails -> wait ~2-4 min
 try 3 fails -> wait ~4-8 min
 try 4 fails -> FAILED -> on_failure_callback -> alert
```

Why backoff and jitter? If an API is down and 200 tasks retry every 60 seconds in
lockstep, they hammer it the moment it comes back (a *thundering herd*). Spreading
retries out gives the dependency room to recover.

Per-task overrides express intent: `fetch_fx_rates` gets `retries=5` (flaky external
API), the sensors get `retries=0` (their own `timeout` is the policy), and the
`quality_gate` gets `retries=0` (data will not improve by waiting).

**Retries require idempotency** (doc 03). A retry after a partial write must not
duplicate data. That is why every write in this repo is an overwrite or a
transactional delete+insert.

## 3. Timeouts: bound every wait

| Setting | Scope | Repo value |
|---|---|---|
| `execution_timeout` | One try of one task | 30 min default, 20 min for load |
| Sensor `timeout` | Total sensor wait (all pokes) | 6 h |
| `dagrun_timeout` | Whole DAG run | 8 h ingest, 2 h reporting |
| HTTP client `timeout` | One request | 10 s |

Without `execution_timeout`, a task blocked on a dead socket holds a slot forever
and the run never finishes. `tests/dags/test_dag_integrity.py` enforces that every
non-sensor task has one. A timed-out try raises `AirflowTaskTimeout` and is retried
like any other failure.

## 4. Callbacks and alerting

Airflow 2.x calls functions you register at key moments:

| Callback | Level | Called with |
|---|---|---|
| `on_failure_callback` | Task or DAG | context dict |
| `on_retry_callback` | Task | context dict |
| `on_success_callback` | Task or DAG | context dict |
| `on_execute_callback` | Task | context dict (before execute) |
| `on_skipped_callback` | Task (2.9+) | context dict |
| `sla_miss_callback` | DAG (2.x only) | dag, task lists, slas, blocking TIs |

This repo's callbacks (`src/ecom_pipeline/alerting.py`) follow three rules:

1. **Never raise.** `send_alert` catches every exception and returns `False`. A
   crashing callback is logged and swallowed by Airflow, but it can hide the real
   failure and you lose the alert.
2. **Be fast.** 5-second webhook timeout.
3. **Include what on-call needs:** DAG, task (with map index), partition, run id,
   try number, exception and log URL. See `build_failure_message`.

Retries only log (`task_retry_callback`); final failures page. Alert fatigue kills
on-call rotations: a retry that succeeds is not an incident.

Because the callbacks only read attributes from the context, they are unit-tested
with `SimpleNamespace` fakes in `tests/test_alerting.py`, no Airflow needed.

Production alerting usually combines several channels: Slack/Teams webhooks for
team awareness, PagerDuty/Opsgenie for tier-1 DAGs, and metrics (StatsD/OpenTelemetry
-> Prometheus/Datadog) for dashboards like "task duration p95" or "DAG runs failed".

## 5. SLAs (Airflow 2.x) and what replaced them

```python
@task(sla=timedelta(hours=4), ...)   # on load_partition
def load_partition(...): ...

@dag(..., sla_miss_callback=sla_miss_callback)
```

In 2.x, an SLA says: "this task should have *succeeded* within N after the end of
the scheduled data interval". The scheduler records misses in the `sla_miss` table,
shows them in the UI and calls `sla_miss_callback`. Caveats that make SLAs a classic
interview topic:

- They are evaluated only for **scheduled** runs (not manual or backfill runs).
- They are measured from the scheduled time, not from when the task started, so a
  slow upstream causes a downstream SLA miss (which is usually what the business
  means: "report ready by 04:00").
- The implementation was a known weak spot (miss detection inside the scheduler loop,
  surprising behaviour with catchup), and SLAs were **removed in Airflow 3**. Airflow
  3.1 introduced **Deadline Alerts** (deadline relative to a reference such as the
  DAG run's logical date or queued time, with a callback).

Alternatives that work on any version: a `dagrun_timeout`, an external freshness
monitor ("max(order_date) in the warehouse is older than 30 hours -> page"), or data
observability tools. Freshness checks on the *data* are often more meaningful than
checks on the *task*.

## 6. Pools and concurrency limits

Concurrency is controlled at several levels; a task runs only if **all** allow it:

```
 [core] parallelism                 max running TIs per scheduler (16 here)
   DAG max_active_runs              runs of one DAG in flight (3 for ingest)
   DAG max_active_tasks             running TIs across all runs of the DAG (8)
     task max_active_tis_per_dag    e.g. 4 country transforms at once
     task max_active_tis_per_dagrun within a single run (2.6+)
     pool slots                     shared budget ACROSS DAGs
```

**Pools** are named slot budgets shared by any task in any DAG. Created by
`airflow-init`:

```bash
airflow pools set duckdb_warehouse 1 "DuckDB allows one writer process at a time"
airflow pools set mock_api 2 "Limit concurrent calls to the FX API"
```

- `duckdb_warehouse` (1 slot) is used by `load.load_partition`, `build_report` and
  `checkpoint_warehouse`. DuckDB permits a single writer process per file, so the
  pool turns a database limitation into a visible scheduling rule instead of random
  "database is locked" errors during backfills.
- `mock_api` (2 slots) protects an external API from a 14-day backfill opening 14
  connections at once.
- A task can take several slots (`pool_slots=2`) to express "heavier" work;
  `priority_weight` and `weight_rule` decide who gets a free slot first.

Typical production pools: one per warehouse/cluster ("snowflake_etl": 10), one per
rate-limited API, one for "expensive" Spark submissions.

## 7. The data-quality gate (write-audit-publish)

Reliability is not only "the task succeeded". A task that loads garbage
successfully is worse than a failed task. The ingest DAG implements
**write-audit-publish (WAP)**:

```
 WRITE    transform_country[*] -> staging/fact_orders/dt=D/country=*.parquet
 AUDIT    quality_gate         -> run_quality_checks(facts, rejected, D)
 PUBLISH  load_partition       -> DELETE+INSERT into mart.fact_orders (only if audit ok)
```

Checks (`src/ecom_pipeline/quality.py`):

| Check | Severity | Rule |
|---|---|---|
| min_row_count | error | rows >= `min_rows` |
| unique_order_id | error | no duplicate keys |
| not_null_keys | error | ids, country, amount_usd, fx_rate not null |
| non_negative_amount | error | amount_usd >= 0 |
| partition_match | error | every row's order_date == D |
| reject_ratio | error | quarantined / total <= 5% |
| all_countries_present | warn | every country in the export produced rows |
| unpaid_share | warn | <= 10% of placed orders unpaid |

Design choices:

- **Quarantine, don't drop.** Invalid rows go to `rejected_orders` with a reason
  (`missing_customer_id`, `invalid_amount`, `unknown_currency`, `out_of_partition`,
  ...). Analysts can inspect them; the reject *ratio* is what blocks.
- **Errors block, warnings inform.** Warnings are logged and returned in XCom.
- **Fail fast.** `AirflowFailException` bypasses retries.
- **Thresholds are configuration** (`ecom_config` Variable -> `RuntimeConfig`), so
  you can relax them during an incident without a deploy.
- `tests/test_pipeline.py::test_quality_gate_blocks_the_load` proves nothing reaches
  the warehouse when the gate fails.

In larger platforms the same pattern uses Great Expectations, Soda, dbt tests, or
Airflow's `SQLColumnCheckOperator` / `SQLTableCheckOperator` from the common.sql
provider. Lakehouse formats (Iceberg branches, Delta) make WAP even cleaner:
write to a branch, audit, then fast-forward/merge.

## 8. Anomaly detection and branching on results

The reporting DAG compares each day's revenue (total and per country) with the
trailing 7-day average and flags moves over 40% (`reporting.detect_anomalies`). The
generator simulates a UK checkout outage on the 13th of each month, so a backfill over
2026-01-01..14 produces exactly one anomaly (GB, about -75%) and the branch routes
to `alerting.send_anomaly_alert`. Every other day routes to `alerting.all_clear`.
This is a pattern worth knowing: **pipelines that monitor the business, not just
themselves.**

## 9. Operability checklist (what "production-ready DAG" means)

- Idempotent tasks, partitioned by data interval
- `retries` + backoff; `AirflowFailException` for non-retryable errors
- `execution_timeout` on every task; sensor `timeout`; `dagrun_timeout`
- Failure callback with partition, try number, log link
- Pools for shared resources; sane `max_active_runs`
- DQ gate before publish; quarantine for bad rows
- Owner, tags, `doc_md` with a runbook link
- DAG integrity tests in CI
- Freshness monitoring on the output tables
- Backfill procedure documented (and tested on a small range)

## 10. Pitfalls

1. `retries=0` everywhere ("we will look at failures"): every network blip pages.
2. `retries=10` with no backoff on a rate-limited API: you make the outage worse.
3. Retries on non-idempotent tasks: duplicated data.
4. Callbacks that raise or call slow services without timeouts.
5. Pools created by hand in the UI of one environment only: tasks referencing a
   missing pool never run. Create pools in code (init job, Helm, Terraform, API).
6. Data-quality checks *after* publish: consumers already read the bad data.

## 11. Check yourself

1. Which errors should skip retries, and how do you do that in Airflow?
2. What problem does exponential backoff with jitter solve?
3. What is the difference between `execution_timeout` and a sensor's `timeout`?
4. Why does this repo use a pool with one slot?
5. Name two limitations of 2.x SLAs and what Airflow 3 offers instead.
6. Describe write-audit-publish in three steps.
7. Why should callbacks never raise?

### Answers

1. Non-transient ones: bad input data, contract violations (HTTP 400, schema
   change), code bugs. Raise `AirflowFailException` (or set `retries=0` on the task).
2. Synchronised retries overwhelming a recovering dependency (thundering herd); it
   also gives transient problems time to clear.
3. `execution_timeout` limits one try of a task's execution; a sensor's `timeout`
   limits the total time it may wait across all pokes/reschedules.
4. DuckDB allows one writer process per database file; the pool serialises all
   warehouse access across DAGs and backfill runs.
5. Only scheduled runs are checked; measured from schedule not start; fragile
   implementation. Airflow 3 removed them; 3.1 adds Deadline Alerts.
6. Write to staging, audit it with checks, publish atomically only if checks pass.
7. An exception in a callback can mask the original failure and the alert is lost;
   callbacks also run inside Airflow processes, so they must be fast and safe.
