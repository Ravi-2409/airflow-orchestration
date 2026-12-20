# 05 - Sensors, Deferrable Operators, Dynamic Task Mapping and Datasets

> Reading time: ~30 minutes. Code references: `dags/ecom_daily_ingest.py` (sensors,
> mapping), `dags/ecom_daily_reporting.py` (datasets, mapping),
> `plugins/ecom_airflow/datasets.py`, `src/ecom_pipeline/partitions.py`.

These four features answer one family of questions: **how does a pipeline react to
the outside world and to the shape of the data?**

## Part A - Sensors

### A.1 What a sensor is

A sensor is an operator whose job is to **wait until a condition is true**: a file
exists, a partition landed in Hive/BigQuery, another DAG's task finished, an HTTP
endpoint returns 200, an SQL query returns a row. Internally it calls `poke()`
repeatedly until it returns `True`, or until `timeout` expires.

```python
FileSensor(
    task_id="wait_for_orders",
    fs_conn_id="fs_ecom_landing",              # base path from a Connection
    filepath="orders/dt={{ data_interval_start | ds }}/_SUCCESS",
    mode="reschedule",
    poke_interval=300,                         # every 5 minutes
    timeout=6 * 3600,                          # give up after 6 hours -> failed
    retries=0,
)
```

### A.2 Why wait for `_SUCCESS`, not for `orders.csv`?

Because a file can exist while it is still being written. The upstream contract in
this repo (see `src/ecom_pipeline/mock_data.py::write_landing_partition`) is: write
the data file atomically, **then** write an empty `_SUCCESS` marker. The sensor waits
for the marker, so it can never pick up a half-written file. The same convention is
used by Hadoop/Spark output committers. Alternatives: a manifest file listing
expected files with checksums, or an event (S3 notification -> queue -> Dataset).

### A.3 The three waiting modes

```
 poke mode          reschedule mode            deferrable (async)
 ---------          ---------------            ------------------
 worker slot        worker slot only           worker slot only to
 held the whole     during each poke;          start; then a trigger
 time (sleeping)    between pokes the task     waits inside the
                    is up_for_reschedule       triggerer (asyncio)

 |#############|    |#|   |#|   |#|   |#|      |#|..........trigger..|#|
 0            6h    0    5m    10m   15m       0                     done
```

| Mode | Slot usage | Latency | Use when |
|---|---|---|---|
| `poke` (default) | Whole wait | Lowest | Wait is seconds to ~1 minute |
| `reschedule` | Only during pokes | ~poke_interval | Wait is minutes to hours |
| deferrable | None while waiting | Low, event-driven | Many long waits; triggerer available |

The failure scenario to remember: **sensor deadlock**. 32 worker slots, 40 DAGs each
with a poke-mode sensor waiting for an upstream that itself needs a slot to run.
All slots are full of sleeping sensors; nothing else can run. Reschedule mode and
deferrable operators exist to prevent this. This repo uses reschedule mode because
it needs no extra component, and the compose file runs a triggerer anyway so you can
experiment with deferrable mode.

### A.4 Deferrable operators in more depth

A deferrable operator calls `self.defer(trigger=SomeTrigger(...),
method_name="execute_complete")`. The task instance moves to state `deferred`, its
worker slot is released, and the **triggerer** runs the trigger's async `run()`
method. When the trigger yields an event, the task is scheduled again and resumes in
`execute_complete`.

```
 worker: execute() -> defer(trigger) ----X (slot freed)
 triggerer:            trigger.run(): await ... yield TriggerEvent(...)
 worker:                                     execute_complete(event) -> success
```

- Many built-in operators accept `deferrable=True` (e.g. `TimeDeltaSensor`,
  dbt Cloud, Databricks, BigQuery, EMR, Glue, Kubernetes pod operators...). In recent
  2.x versions `FileSensor` also accepts `deferrable=True`; check your version.
- `[operators] default_deferrable = true` flips the default for operators that
  support it.
- One triggerer handles ~1,000 triggers; run 2+ triggerers for HA.
- Triggers must be async and non-blocking; a blocking call in a trigger stalls all
  triggers in that process.
- Biggest win: long-running *remote* jobs (a 2-hour Spark job on EMR/Databricks).
  The worker would otherwise sit idle for two hours.

### A.5 Sensor best practices

- Always set `timeout` (the default is **7 days**) and make the timeout raise an
  alert. `soft_fail=True` marks the sensor *skipped* on timeout instead of failed;
  use it only when missing data is acceptable.
- Avoid `ExternalTaskSensor` between DAGs where Datasets fit better (no execution
  date alignment headaches, no polling).
- Keep `poke()` cheap: one `stat` call or one lightweight query.
- `exponential_backoff=True` lengthens the interval between pokes for long waits.

## Part B - Dynamic task mapping

### B.1 The problem

The number of countries in the export can change: Nimbus Mart might open in Canada
next month. Before Airflow 2.3 you either hard-coded seven tasks (a code change per
country) or generated tasks from a Variable at parse time (top-level DB access, and
the DAG shape changes for *all* runs).

**Dynamic task mapping** creates task instances **at run time** from upstream data:

```python
@task(max_active_tis_per_dag=4, map_index_template="{{ country_label }}")
def transform_country(country: str, data_interval_start=None) -> dict:
    get_current_context()["country_label"] = country     # nicer UI labels
    return run(SETTINGS, to_partition(data_interval_start), country)

transform_country.expand(country=staged["countries"])     # one TI per country
```

```
 stage_partition -> XCom countries = ["BR","DE","FR","GB","IN","JP","US"]
                         |
                         v  (expanded when stage_partition finishes)
 transform_country[BR] [DE] [FR] [GB] [IN] [JP] [US]   <- 7 mapped TIs
                         |
                         v
 load_partition(country_results)   <- receives a lazy list of 7 small dicts
```

### B.2 The API surface

| Call | Effect |
|---|---|
| `.expand(x=[...])` | One TI per element |
| `.expand(x=[..], y=[..])` | Cartesian product |
| `.partial(a=1).expand(x=...)` | Fixed args + mapped args |
| `.expand_kwargs([{...}, {...}])` | One TI per kwargs dict |
| `xcomarg.map(fn)` | Transform elements lazily before expanding |
| `xcomarg.zip(other)` | Pair elements of two lists |

- Works for classic operators too: `BashOperator.partial(task_id="x").expand(
  bash_command=[...])`.
- Each mapped TI has a `map_index` (0..n-1), its own retries, logs and state; you can
  clear just one.
- The downstream task receives a **lazy sequence** of results
  (`LazyXComAccess`), loaded from XCom when iterated.
- Limits: `[core] max_map_length` (default 1024) per mapped task; above that, the
  upstream fails. Thousands of mapped TIs also mean thousands of rows the scheduler
  must manage.
- `map_index_template` (2.9+) renders a readable label in the UI.

### B.3 Concurrency control for mapped tasks

`max_active_tis_per_dag=4` caps how many country transforms run at once across all
runs of the DAG (`max_active_tis_per_dagrun`, 2.6+, caps within one run). Combine with
**pools** when the limit protects a shared resource (doc 06).

### B.4 Design rules

- Map over **metadata** (partitions, countries, table names, file paths), never over
  rows. Seven tasks are great; seven million are a DDoS on your scheduler. If the
  fan-out is large, batch it (`expand` over chunks of 100 files).
- Make each mapped task **write only its own output** (`country=DE.parquet`) so
  they can run in parallel and be retried independently.
- The task that produces the list should own cleanup of the output area:
  `stage_partition` calls `reset_staging()` first, so a country that disappeared
  since the last attempt does not leave a stale file
  (`tests/test_pipeline.py::test_restaging_removes_stale_country_outputs`).
- Reduce step: verify the fan-in. `load_partition` checks that the sum of mapped
  row counts equals what it reads from staging before publishing.

## Part C - Datasets (data-aware scheduling)

### C.1 The problem

`ecom_daily_reporting` must run after `ecom_daily_ingest` loads data. Classic options:

1. Same DAG: couples two teams' code and schedules.
2. Cron at 03:00 and hope ingestion is done: fragile.
3. `ExternalTaskSensor`: needs matching logical dates, polls, holds slots.
4. `TriggerDagRunOperator` in the producer: the producer must know its consumers.

**Datasets** (2.4+) invert the dependency: the producer declares *what data it
updated*; consumers declare *what data they need*.

```python
# plugins/ecom_airflow/datasets.py
FACT_ORDERS = Dataset("duckdb://warehouse/mart/fact_orders")

# producer task
@task(outlets=[FACT_ORDERS], pool="duckdb_warehouse")
def load_partition(...): ...

# consumer DAG
@dag(schedule=[FACT_ORDERS], ...)
def ecom_daily_reporting(): ...
```

### C.2 How it works

```
 load_partition succeeds
        |
        v  scheduler writes a DatasetEvent (uri, source dag/task/run, timestamp)
 dataset_dag_run_queue: consumer "ecom_daily_reporting" waiting on FACT_ORDERS
        |
        v  all datasets in the consumer's schedule have new events?
 create DAG run (run_type = dataset_triggered)
```

- The URI is just an identifier. Airflow does not check that the table exists or
  changed. If the task succeeds, the event fires. *You* are responsible for only
  marking success after the data is really published.
- Events are emitted only on **success** of the task with the outlet.
- A consumer with several datasets (`schedule=[A, B]`) runs when **all** have been
  updated since its last run. Since 2.9 you can write conditions:
  `schedule=(A | B)` or `(A & (B | C))`, and combine time and data with
  `DatasetOrTimeSchedule`.
- **Coalescing:** several producer events before the consumer starts produce **one**
  consumer run, whose data interval spans the triggering runs. This repo's
  `resolve_partitions` task handles that by reporting every day in the interval
  (`partitions_for_interval`, tested in `tests/test_partitions.py`).
- The UI's Datasets view shows the producer -> dataset -> consumer graph: built-in
  lineage between DAGs.
- 2.10 added event `extra` metadata (`outlet_events`) and `DatasetAlias`; Airflow 3
  renames Datasets to **Assets** and adds asset-centric authoring (`@asset`).

### C.3 Datasets vs the alternatives

| Approach | Coupling | Polling | Cross-team friendly |
|---|---|---|---|
| Datasets | Loose (via URI) | No | Yes |
| ExternalTaskSensor | Tight (dag_id + task_id + date) | Yes | Meh |
| TriggerDagRunOperator | Producer knows consumer | No | No |
| Shared cron offset | Implicit, by time | No | Fragile |

When are Datasets *not* enough? When the dependency is on data outside Airflow (a
file dropped by a partner): use a sensor or an external event that updates a dataset
through the REST API (`POST /api/v1/datasets/events`, 2.9+).

## Part D - Putting it together in this repo

```
 FileSensor x2 (reschedule)   -> waits for upstream files without hogging slots
 custom operator (pool=mock_api, retries=5) -> fetches external reference data
 @task stage (multiple_outputs) -> discovers the fan-out list
 .expand over countries (max 4 at once)     -> parallel transforms
 quality gate -> load (pool=duckdb_warehouse, outlets=[FACT_ORDERS])
     ==== Dataset event ====>  reporting DAG: resolve interval -> .expand over days
```

## Pitfalls

1. Poke-mode sensors with long timeouts: slot starvation.
2. Sensor `timeout` left at 7 days: problems surface a week late.
3. Mapping over a list built at parse time instead of an upstream XCom: the DAG
   shape changes for every run, and top-level code gets expensive.
4. Mapping over huge lists (rows/files by the hundred thousand).
5. Forgetting the empty case: expanding over an empty list *skips* the mapped task,
   and with default trigger rules everything downstream is skipped too. Decide
   whether "no data" should be a skip or a failure. Here `stage_partition` raises
   `EmptyInputError` on an empty export, so a day can never be skipped silently.
6. Assuming one consumer run per producer run with Datasets.
7. Marking a dataset as updated from a task that only *started* an asynchronous job.
8. Typos in dataset URIs between two files: define them once and import them.

## Check yourself

1. Poke vs reschedule vs deferrable: which frees the worker slot between checks?
2. What component must be running for deferrable operators?
3. Why does the sensor wait for `_SUCCESS`?
4. What is `map_index`, and can you retry one mapped task instance alone?
5. The countries list has 5,000 entries. What do you do?
6. Two producer runs complete within one minute. How many consumer runs?
7. How do you trigger a Dataset-scheduled DAG from an external system?

### Answers

1. Reschedule (between pokes) and deferrable (for the whole wait); poke holds it.
2. The triggerer.
3. The marker is written after the data file is complete, so its presence guarantees
   a complete file; the data file alone might be partially written.
4. The index of a mapped task instance (0..n-1); yes, clear only that index.
5. Batch: map over chunks (e.g. 50 batches of 100), or push the per-country loop into
   the compute engine; also check `max_map_length` (1024 default).
6. Usually one (events are coalesced), with an interval covering both.
7. Create a dataset event via the REST API (2.9+), or have a small producer DAG/sensor
   that emits the dataset on behalf of the external system.
