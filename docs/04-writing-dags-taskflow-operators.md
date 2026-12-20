# 04 - Writing DAGs: TaskFlow, Operators, XCom, TaskGroups, Branching, Hooks

> Reading time: ~30 minutes. Code references: `dags/ecom_daily_ingest.py`,
> `dags/ecom_daily_reporting.py`, `dags/ecom_maintenance.py`,
> `plugins/ecom_airflow/hooks/mock_api_hook.py`,
> `plugins/ecom_airflow/operators/fx_rates_operator.py`, `plugins/ecom_airflow/defaults.py`.

## 1. Two ways to define tasks

### Classic operators

An **operator** is a class describing one kind of work (`BashOperator`,
`PythonOperator`, `FileSensor`, `SnowflakeOperator`, `KubernetesPodOperator`...).
You instantiate it with a `task_id` inside a DAG and wire dependencies with `>>`.

```python
quality_gate = PythonOperator(
    task_id="quality_gate",
    python_callable=_quality_gate,
    op_kwargs={"partition": "{{ data_interval_start | ds }}"},  # templated
    retries=0,
)
transformed >> quality_gate >> load
```

### TaskFlow API (`@task`, Airflow 2.0+)

Decorate a Python function; calling it inside a DAG creates a task, and passing one
task's return value into another creates **both** the XCom hand-off and the
dependency.

```python
@task(multiple_outputs=True)
def stage_partition(data_interval_start=None) -> dict:
    return stage(SETTINGS, to_partition(data_interval_start))

staged = stage_partition()                        # an XComArg, not a dict!
transform(staged["countries"])                    # dependency + XCom wiring
```

Key details:

- Parameters named like context variables (`data_interval_start`, `run_id`, `ti`,
  `params`...) with a default of `None` are **injected** from the task context.
- `staged` is an `XComArg`, a *reference* to a future value. It is resolved on the
  worker when the downstream task runs, never at parse time.
- `multiple_outputs=True` pushes each dict key as its own XCom, so
  `staged["countries"]` refers to just that key.
- Variants: `@task.branch`, `@task.short_circuit`, `@task.sensor`,
  `@task.virtualenv`, `@task.external_python`, `@task.docker`,
  `@task.kubernetes`, `@task.bash` (2.9+).

### Which one when?

| Situation | Prefer |
|---|---|
| Python glue calling your package | `@task` |
| Integration with an external system | Provider operator / your own operator |
| Shell command or CLI | `BashOperator` / `@task.bash` |
| Heavy or conflicting dependencies | `KubernetesPodOperator`, `@task.docker`, `@task.virtualenv` |
| Same pattern reused by many teams | Custom operator |

This repo deliberately uses both styles so you can compare them.

## 2. Anatomy of a DAG file

```python
@dag(
    dag_id="ecom_daily_ingest",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),   # fixed, tz-aware
    catchup=False,
    max_active_runs=3,
    default_args=DEFAULT_ARGS,          # applied to every task
    tags=["ecommerce", "ingestion", "producer", "tier-1"],
    doc_md=__doc__,                     # rendered in the UI
)
def ecom_daily_ingest():
    ...                                 # tasks + dependencies
ecom_daily_ingest()                     # creates the DAG object at import time
```

`default_args` (in `plugins/ecom_airflow/defaults.py`) apply to **tasks**, not to the
DAG: owner, retries, retry backoff, `execution_timeout`, callbacks. Putting them in
one shared module means every DAG gets a sane reliability baseline, and code review
only has to check one place.

## 3. Templating (Jinja)

Every operator declares `template_fields`. Strings in those fields are rendered
with Jinja **on the worker, just before execution**, with the task context:

```python
FileSensor(
    task_id="wait_for_orders",
    filepath="orders/dt={{ data_interval_start | ds }}/_SUCCESS",  # template field
)
```

Useful things available in templates: `ds`, `data_interval_start/end`, `run_id`,
`dag_run.conf`, `params`, `var.value.x`, `var.json.x`, `conn.my_conn.host`,
`ti.xcom_pull(...)`, `macros.ds_add(ds, -1)`.

Rules:

- Only fields in `template_fields` are rendered. A Jinja string in any other argument
  stays literal (a classic bug).
- TaskFlow function arguments are templated as well (they are `op_kwargs` of the
  underlying operator), but prefer context injection in Python code.
- Rendered values are strings, unless the DAG sets
  `render_template_as_native_obj=True`.
- Check rendering in the UI's "Rendered Template" tab, or with
  `airflow tasks render <dag_id> <task_id> <date>`.

## 4. XCom: passing *small* metadata

XCom ("cross-communication") stores small values keyed by
`(dag_id, run_id, task_id, map_index, key)` in the metadata DB. A task's return value
is pushed under the key `return_value`.

What goes in XCom in this repo, and what does not:

| In XCom (small) | Not in XCom (big) |
|---|---|
| `{"countries": ["BR", ...], "orders_rows": 1560}` | The orders DataFrame |
| `{"country": "DE", "rows": 228, "fact_path": "..."}` | The Parquet file content |
| Quality report summary (dict of failures) | The rejected rows |
| `["2026-01-03", "2026-01-04"]` | The rendered report |

The data travels through files (`data/staging/...`), which would be object storage
in production; XCom carries **pointers and counts**. `tests/test_pipeline.py::
test_stage_returns_small_metadata` even asserts the payload stays under 500 bytes.

Why so strict?

- The default backend serialises to JSON and stores it in a DB column. Large values
  bloat the DB, slow the UI and the scheduler, and on MySQL hit a 64 KB limit.
- Values must be JSON-serialisable (or registered serialisable types).
- A **custom XCom backend** (e.g. the Object Storage XCom backend in the
  `common.io` provider, 2.9+) can transparently push big values to S3/GCS and store
  only a reference. Useful, but it does not make passing gigabytes between workers
  a good idea.

Pulling explicitly:

```python
ti.xcom_pull(task_ids="stage_partition", key="countries")        # Python
"{{ ti.xcom_pull(task_ids='load.load_partition')['rows_loaded'] }}"  # Jinja
```

Note the `load.` prefix: tasks inside a TaskGroup have the group id in their
task_id.

## 5. TaskGroups

A TaskGroup is a **UI and naming** construct: it collapses related tasks into one
box and prefixes their ids (`extract.wait_for_orders`). It has no runtime cost and
no scheduling semantics of its own. Two styles, both in this repo:

```python
# context manager (classic operators)
with TaskGroup(group_id="extract", tooltip="Wait for exports, fetch FX") as extract:
    FileSensor(task_id="wait_for_orders", ...)
    FileSensor(task_id="wait_for_payments", ...)
    FxRatesToLandingOperator(task_id="fetch_fx_rates", ...)

# decorator (TaskFlow), may take arguments and return the last XComArg
@task_group(group_id="transform")
def transform(countries):
    return transform_country.expand(country=countries)
```

`start >> extract >> staged` makes every root of the group depend on `start` and
`staged` depend on every leaf. TaskGroups replaced **SubDAGs**, which were removed
in Airflow 3: SubDAGs ran as separate DAG runs, deadlocked pools, and confused
everyone.

## 6. Branching and trigger rules

### `@task.branch` / `BranchPythonOperator`

Returns the task_id (or list of ids) to follow. Every *other* direct downstream
task is marked `skipped`, and skips propagate downstream.

```python
@task.branch
def route_alerts(reports: list[dict]) -> str:
    if any(r["anomalies"] for r in reports):
        return "alerting.send_anomaly_alert"
    return "alerting.all_clear"
```

### The join problem

```
                 +--> alerting.send_anomaly_alert --+
 route_alerts ---|                                  +--> done
                 +--> alerting.all_clear -----------+
```

With the default trigger rule `all_success`, `done` would be **skipped**, because one
of its parents is always skipped. Hence:

```python
done = EmptyOperator(task_id="done", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
```

### Trigger rules cheat sheet

| Rule | Runs when upstream... |
|---|---|
| `all_success` (default) | all succeeded |
| `all_failed` | all failed or upstream_failed |
| `all_done` | all finished, any state (cleanup tasks) |
| `one_success` / `one_failed` | at least one succeeded / failed |
| `none_failed` | none failed (skips allowed) |
| `none_failed_min_one_success` | none failed and at least one success (joins) |
| `none_skipped` | none skipped |
| `always` | regardless |

For "always clean up resources" prefer **setup/teardown tasks** (2.7+,
`.as_teardown(setups=...)`), which also handle clearing correctly.

### ShortCircuitOperator

`dags/ecom_maintenance.py` uses `ShortCircuitOperator`: if the callable returns a
falsy value, **all** downstream tasks are skipped (configurable with
`ignore_downstream_trigger_rules`). Use it for "stop here if there is nothing to
do"; use branching for "choose one of several paths".

## 7. Connections, Variables and secrets

**Connections** store how to reach a system (type, host, port, login, password,
extras). **Variables** store small configuration values. Both can live in the
metadata DB (UI/CLI), in **environment variables**, or in a **secrets backend**
(AWS Secrets Manager / SSM, GCP Secret Manager, Azure Key Vault, HashiCorp Vault).
Lookup order: secrets backend -> environment variables -> metadata DB.

This repo uses environment variables (see `docker-compose.yml`):

```yaml
AIRFLOW_CONN_ECOM_MOCK_API: http://mock-api:8000                 # URI form
AIRFLOW_CONN_FS_ECOM_LANDING: '{"conn_type": "fs",
                                "extra": {"path": "/opt/airflow/data/landing"}}'  # JSON
AIRFLOW_VAR_ECOM_CONFIG: '{"max_reject_ratio": 0.05, "anomaly_threshold": 0.4}'
```

- `AIRFLOW_CONN_<CONN_ID>` -> connection id `ecom_mock_api` (lower-cased).
- `AIRFLOW_VAR_<KEY>` -> Variable `ecom_config`.
- Env-defined ones do not appear in the UI list and cannot be edited there, which is
  usually what you want for infrastructure-as-code.

Reading a Variable correctly (`plugins/ecom_airflow/defaults.py`):

```python
def runtime_config() -> RuntimeConfig:
    from airflow.models import Variable          # inside a function = inside a task
    raw = Variable.get("ecom_config", default_var={}, deserialize_json=True)
    return RuntimeConfig.from_mapping(raw)
```

Calling it at module level would run on every parse (doc 02). In templates,
`{{ var.json.get('ecom_config', {}) }}` is safe: it is rendered at run time.

## 8. Writing a custom hook

A **hook** turns a Connection into a client. Operators use hooks; DAG code never
handles credentials.

```python
class MockApiHook(BaseHook):
    conn_name_attr = "mock_api_conn_id"
    default_conn_name = "ecom_mock_api"
    conn_type = "http"
    hook_name = "E-commerce mock FX API"

    def get_conn(self) -> FxApiClient:
        conn = self.get_connection(self.mock_api_conn_id)  # env / secrets / DB
        return FxApiClient(f"http://{conn.host}:{conn.port}", timeout=self.timeout)
```

The actual HTTP code is in `src/ecom_pipeline/api_client.py`, with no Airflow
import, and is tested against a real local HTTP server in
`tests/test_api_client.py`. The hook is a thin adapter: Connection in, client out.

## 9. Writing a custom operator

`plugins/ecom_airflow/operators/fx_rates_operator.py`:

```python
class FxRatesToLandingOperator(BaseOperator):
    template_fields = ("partition_date", "landing_dir")    # rendered before execute

    def __init__(self, *, partition_date, landing_dir,
                 mock_api_conn_id="ecom_mock_api", **kwargs):
        super().__init__(**kwargs)       # task_id, retries, pool... handled by base
        self.partition_date = partition_date                  # store only: no I/O!
        self.landing_dir = landing_dir
        self.mock_api_conn_id = mock_api_conn_id

    def execute(self, context):
        hook = MockApiHook(self.mock_api_conn_id)
        try:
            payload = hook.get_conn().get_fx_rates(self.partition_date)
        except PermanentApiError as err:
            raise AirflowFailException(str(err)) from err      # no retries
        path = write_fx_rates(Path(self.landing_dir), self.partition_date, payload)
        return {"path": str(path), "n_rates": len(payload["rates"])}  # small XCom
```

Design decisions worth explaining in an interview:

- **`__init__` runs at parse time** for every task on every parse: store arguments
  only.
- **Error taxonomy.** `TransientApiError` (timeouts, 429, 5xx) is re-raised as is,
  so Airflow retries with exponential backoff. `PermanentApiError` (400, bad
  payload) becomes `AirflowFailException`, which fails the task immediately without
  burning retries. Retrying a bad request five times only delays the alert.
- **Retries live in one layer** (Airflow), not in the client too. Otherwise 3 client
  retries x 6 task tries = 18 calls per failure.
- **Land the raw response** so downstream steps can be re-run without calling the
  API again (determinism, doc 03).
- Return a **small** dict for XCom.

`tests/dags/test_custom_operator.py` runs the operator against a live local server
with a Connection supplied via `AIRFLOW_CONN_TEST_FX_API`, no metadata DB needed.

## 10. Where to put shared code

```
plugins/            # on sys.path; Airflow also scans it for AirflowPlugin classes
  ecom_airflow/     # hooks, operators, datasets, default_args (may import airflow)
src/ecom_pipeline/  # business logic (must NOT import airflow), shipped as a package
dags/               # DAG files only
```

`plugins/.airflowignore` excludes `ecom_airflow` from Airflow's plugin scan: the
plugin manager imports every `.py` file in that folder looking for `AirflowPlugin`
classes, which this package does not define. It stays importable because the folder
is on `sys.path`.

Alternatives: package your operators as a pip-installable internal provider
(`company-airflow-providers`) and bake it into the image. That is the cleanest option
at scale, because DAG repos then pin a version.

## 11. Pitfalls

1. Calling a TaskFlow function outside a DAG and expecting its return value: you get
   an `XComArg`, not data.
2. Returning a DataFrame from a task. Write it to storage and return a path.
3. Forgetting the TaskGroup prefix in `xcom_pull(task_ids=...)` or a branch return
   value.
4. Branch returning a task that is not a *direct* downstream: error at runtime.
5. A join after a branch without `none_failed_min_one_success`.
6. Putting Jinja in a non-templated argument.
7. Doing I/O in an operator's `__init__`.

## 12. Check yourself

1. What is the difference between `staged` and the dict returned by
   `stage_partition`?
2. Why is `quality_gate` raising `AirflowFailException` rather than `ValueError`?
3. A task after a branch is skipped although its branch ran. Why?
4. Where do `AIRFLOW_CONN_*` variables sit in the lookup order?
5. What runs at parse time in a custom operator?
6. Give two reasons to keep XComs small.

### Answers

1. `staged` is an `XComArg` (a lazy reference resolved at run time on the worker);
   the dict exists only when the task runs, stored as XComs.
2. A data-quality failure will not fix itself on retry; `AirflowFailException` fails
   immediately without consuming retries, so the alert goes out at once.
3. It is a join with the default `all_success` rule and one of its parents was
   skipped; use `none_failed_min_one_success`.
4. After the configured secrets backend, before the metadata DB.
5. `__init__` (and module-level code); keep it free of I/O.
6. They live in the metadata DB (bloat, slow UI/scheduler, MySQL 64 KB limit) and
   must be serialisable; large data belongs in object storage or the warehouse.
