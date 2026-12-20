# 02 - Airflow Architecture: Components, Executors and the Run Lifecycle

> Reading time: ~25 minutes. Code references: `docker-compose.yml`, `Dockerfile`,
> `dags/`. Version: Airflow 2.10 (Airflow 3 differences are flagged).

## 1. The big picture

Airflow is not one program. It is a set of cooperating processes that share one
database, the **metadata DB**. Understanding who does what is the key to debugging
almost every production problem ("my task is stuck in queued", "my DAG is missing",
"the UI is slow").

```
                  +-------------------+
   DAG files ---> |  DAG processor    |  parses *.py, serialises DAGs
   (dags/)        |  (inside the      |----------------------------+
                  |   scheduler in 2.x)|                            |
                  +-------------------+                            v
                                                      +---------------------+
   +-------------+   reads serialized DAGs, state     |     METADATA DB     |
   |  Webserver  |<---------------------------------->|  (Postgres/MySQL)   |
   |  (UI + API) |                                    |  dag, dag_run,      |
   +-------------+                                    |  task_instance,     |
                                                      |  xcom, pool, conn,  |
   +-------------+  creates DAG runs, decides which   |  variable, dataset  |
   |  Scheduler  |  task instances are ready, sends ->|  ...                |
   |             |  them to the executor              +---------------------+
   +------+------+                                          ^        ^
          | executor interface                              |        |
          v                                                 |        |
   +---------------------------+   run tasks, write state  |        |
   | Executor -> Workers       |----------------------------+        |
   | Local: subprocesses       |                                     |
   | Celery: queue + workers   |   deferred tasks hand over to       |
   | Kubernetes: 1 pod / task  |   +-------------+                   |
   +---------------------------+   |  Triggerer  |-------------------+
                                   |  (asyncio)  |
                                   +-------------+
```

In this repo `docker-compose.yml` starts exactly these pieces: `postgres` (metadata
DB), `airflow-init` (one-shot setup), `airflow-webserver`, `airflow-scheduler`
(which also runs the DAG processor and, with LocalExecutor, the workers) and
`airflow-triggerer`.

## 2. Component by component

### 2.1 Metadata database

The single source of truth: which DAGs exist (serialised), every DAG run and task
instance with its state, XComs, Variables, Connections (encrypted with the Fernet
key), pools, dataset events, import errors, and more.

- Use **Postgres** (most common) or MySQL in production. SQLite only supports the
  SequentialExecutor and is for experiments.
- It is the most common bottleneck at scale. Symptoms: slow UI, scheduler loop
  slowness, "too many connections". Mitigations: PgBouncer, regular cleanup with
  `airflow db clean --clean-before-timestamp ...`, avoiding top-level DB queries in
  DAG files, keeping XComs small.

### 2.2 Scheduler

The heart of Airflow. It runs a loop that, roughly:

1. Creates new **DAG runs** whose schedule says they are due (and whose data
   interval has ended, see doc 03), within `max_active_runs`.
2. For each running DAG run, evaluates dependencies and **trigger rules** to find
   task instances that can run, and moves them to `scheduled`.
3. Checks **concurrency limits** (global `parallelism`, per-DAG `max_active_tasks`,
   per-task `max_active_tis_per_dag`, **pool** slots) and moves eligible ones to
   `queued`, handing them to the **executor**.
4. Processes executor events (success/failure), handles retries, timeouts of
   zombies, and SLA checks (2.x).

You can run several schedulers for high availability (Airflow 2.0+). They
coordinate through row-level locks (`SELECT ... FOR UPDATE SKIP LOCKED`) in the
metadata DB, which is why Postgres 12+/MySQL 8+ is required for HA.

### 2.3 DAG processor (parsing)

DAG files are Python modules. Someone has to *execute* them to discover the DAGs
they define. In Airflow 2.x the scheduler forks DAG-processor subprocesses by
default (it can be a standalone `airflow dag-processor` with
`[scheduler] standalone_dag_processor = True`; in Airflow 3 it is always separate).

Important consequences:

- Each file is re-parsed periodically (`min_file_process_interval`, default 30 s);
  new files are discovered every `dag_dir_list_interval` (default 5 min).
- **Top-level code runs on every parse.** A `Variable.get()` or an API call at
  module level becomes thousands of DB queries or HTTP calls per hour. That is why
  `dags/*.py` here import pandas/DuckDB only inside tasks, and why
  `tests/test_dag_static.py` fails the build if someone adds such calls.
- A parse taking longer than `dagbag_import_timeout` (30 s) is an import error.
- The result is **serialised** to JSON in the DB. The webserver only reads that
  serialised form; it never executes your DAG code (a security and stability win).

### 2.4 Webserver (Airflow 3: API server)

Flask app with the UI and REST API (`/api/v1`). It reads state from the DB and lets
users trigger, clear, mark tasks, view logs, manage Variables/Connections/Pools.
In Airflow 3 it is replaced by the `api-server` (FastAPI) and a React UI, and
tasks talk to it through the **Task Execution API** instead of the DB directly.

### 2.5 Executor and workers

The executor is a *pluggable strategy* that decides **where and how** a queued task
instance actually runs. The scheduler calls it; the workers execute
`airflow tasks run <dag_id> <task_id> <run_id> ...` for each task.

| Executor | How tasks run | Good for |
|---|---|---|
| Sequential | One at a time, in scheduler | SQLite demos only |
| Local | Subprocesses on scheduler host | Small teams, this repo |
| Celery | Queue (Redis/RabbitMQ) + workers | Steady load, many short tasks |
| Kubernetes | One pod per task | Isolation, bursty load |
| CeleryKubernetes | Celery default, K8s per queue | Mixed workloads (2.x) |

Trade-offs worth memorising:

- **LocalExecutor**: zero extra infrastructure; scale = one machine. If the
  scheduler host dies, running tasks die with it.
- **CeleryExecutor**: workers are long-lived, so task start latency is low (no pod
  startup). Needs a broker (Redis/RabbitMQ) and a result backend, and worker
  autoscaling (KEDA on Kubernetes) to save money. All tasks share the worker
  image and its dependencies.
- **KubernetesExecutor**: each task gets its own pod with its own image, CPU and
  memory (`executor_config` / `pod_override`). Perfect isolation and scale-to-zero,
  but 10-60 s pod-startup overhead per task and heavy load on the K8s API for
  thousands of tiny tasks.
- Since **2.10**, you can configure *multiple executors* at once and choose per
  task (`executor="KubernetesExecutor"`), replacing the hybrid executors.

### 2.6 Triggerer

Runs **deferrable** operators' triggers: small `asyncio` coroutines that wait for
something (a time, a file, a job to finish) without occupying a worker slot. One
triggerer process can host about a thousand concurrent triggers
(`[triggerer] default_capacity`). If no triggerer runs, deferred tasks wait forever
in state `deferred`. Doc 05 explains when to use it.

## 3. Life of a DAG run, step by step

Take the scheduled run of `ecom_daily_ingest` for 5 January 2026.

```
 t = 2026-01-06 00:00 UTC  (end of the data interval [Jan 5, Jan 6))
   |
   | scheduler: interval complete -> create DagRun
   |   run_id      = scheduled__2026-01-05T00:00:00+00:00
   |   logical_date = 2026-01-05 00:00  (= data_interval_start for cron schedules)
   v
 DagRun state: queued -> running
   |
   | task instances: none -> scheduled -> queued -> running -> success
   |                                                   \-> up_for_retry -> ...
   |                                                   \-> failed
   |   sensors in reschedule mode: running -> up_for_reschedule -> ... -> success
   |   deferrable tasks: running -> deferred (triggerer) -> scheduled -> running
   v
 all leaves done -> DagRun success (or failed) -> callbacks fire
```

### 3.1 Task-instance states

| State | Meaning |
|---|---|
| none | Not yet considered (dependencies not met) |
| scheduled | Dependencies met, waiting for capacity |
| queued | Sent to executor, waiting for a worker |
| running | Executing on a worker |
| success / failed | Final states |
| up_for_retry | Failed, will retry after `retry_delay` |
| up_for_reschedule | Sensor in reschedule mode, poke again later |
| deferred | Suspended; a trigger runs in the triggerer |
| skipped | Branch not taken / short-circuit / soft-fail |
| upstream_failed | An upstream failed and trigger rule needs success |
| removed | Task no longer in the DAG (e.g. mapped index gone) |

### 3.2 What decides that a task can run?

1. **Trigger rule** of the task against its upstream states (default
   `all_success`; others: `all_done`, `one_failed`, `none_failed`,
   `none_failed_min_one_success`, `all_skipped`, ...). See doc 04.
2. `depends_on_past` (same task succeeded in the previous run) and
   `wait_for_downstream` if set.
3. Capacity: global `parallelism` (default 32), DAG `max_active_tasks` (16),
   task `max_active_tis_per_dag` / `max_active_tis_per_dagrun`, and **pool slots**
   (`default_pool` has 128).
4. Executor/worker availability (Celery queue, K8s quota).

If a task is "stuck in scheduled", the answer is almost always number 3. If it is
"stuck in queued", look at number 4 (no worker consuming that queue, pod pending).

## 4. Where code runs (a common interview trap)

| Code | Runs where | When |
|---|---|---|
| Module top level of a DAG file | DAG processor | Every parse (~30 s) |
| `Operator.__init__` | DAG processor | Every parse |
| `template_fields` rendering | Worker | Just before execute |
| `execute()` / `@task` body | Worker | Each try of the task |
| `on_failure_callback` (task) | Worker | After the task fails (2.x) |
| DAG-level callbacks | DAG processor / scheduler | After run state change |
| Trigger `run()` (async) | Triggerer | While deferred |

So: never open a connection in `__init__`, never read a Variable at top level, and
never assume a file written by one task is visible to the next one unless both run
on a shared filesystem (true here with LocalExecutor + a Docker volume; false with
Celery/Kubernetes unless you use object storage). In production, intermediate data
belongs in S3/GCS/ADLS or the warehouse.

## 5. The repo's deployment, explained line by line

From `docker-compose.yml`:

- `AIRFLOW__CORE__EXECUTOR: LocalExecutor` - tasks are subprocesses of the
  scheduler container. Any `AIRFLOW__SECTION__KEY` env var overrides `airflow.cfg`.
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` - points to the `postgres` service.
- `AIRFLOW__CORE__FERNET_KEY` - encrypts Connection passwords in the DB. Empty is
  allowed locally (no encryption); never in production.
- `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "true"` - new DAGs do not start
  running the moment they are deployed.
- `PYTHONPATH: /opt/airflow/src:/opt/airflow/plugins` - makes `ecom_pipeline` and
  `ecom_airflow` importable by every component.
- `AIRFLOW_CONN_*` / `AIRFLOW_VAR_*` - Connections and Variables from the
  environment (doc 04).
- `airflow-init` - runs `airflow db migrate`, creates the admin user and the two
  pools, then exits. Other services wait for it with
  `condition: service_completed_successfully`.
- `Dockerfile` - extends `apache/airflow:2.10.5-python3.11` and installs our
  dependencies **with the official constraints file**, so pip cannot upgrade a
  library Airflow depends on.

## 6. Scaling the architecture (what to say at senior level)

| Pressure | Symptom | Lever |
|---|---|---|
| Too many DAG files | Slow parsing, stale DAGs | Standalone DAG processor, fewer files, `.airflowignore` |
| Many tasks per minute | Scheduler loop lag | Multiple schedulers, tune `max_tis_per_query` |
| Heavy tasks | OOM on workers | Push compute out (Spark, warehouse), K8s pods with limits |
| DB load | Slow UI, lock waits | PgBouncer, `airflow db clean`, small XComs |
| Bursty workload | Idle workers cost money | KubernetesExecutor or KEDA-scaled Celery |
| Waiting tasks | Slots full of sensors | Reschedule mode or deferrable operators |

## 7. Airflow 3 in one paragraph

Airflow 3.0 (April 2025) keeps the concepts but changes the plumbing: the webserver
became an **API server**; workers talk to it via the **Task Execution API** (tasks
no longer access the metadata DB directly, a big security improvement); the
**DAG processor** is always a separate component; there is **DAG versioning** in the
UI; Datasets are renamed **Assets**; `execution_date` is gone in favour of
`logical_date`; SLAs were removed (Deadline Alerts arrived in 3.1); backfills are
run by the scheduler (`airflow backfill create`); `catchup` defaults to `False`;
and the new **Task SDK** (`from airflow.sdk import dag, task`) is the stable
authoring interface. The patterns in this repo carry over almost unchanged.

## 8. Common pitfalls

- **"My DAG does not appear."** Check `airflow dags list-import-errors`, the file is
  in the DAGs folder, contains both "airflow" and "dag" strings (safe-mode
  heuristic), and the DAG object is created at module level (`ecom_daily_ingest()`
  call at the bottom of the file).
- **"Tasks stuck in queued."** Worker not running / not listening to the queue,
  pool slots exhausted, or (K8s) pods pending on resources.
- **"Zombie tasks."** The worker died without reporting (OOM kill, node lost). The
  scheduler detects missing heartbeats and fails/retries them.
- **"Everything is slow on Monday."** Many DAGs share the same cron minute
  (`0 0 * * *`). Stagger schedules or use pools.

## 9. Check yourself

1. Which component executes the top level of your DAG file, and how often?
2. A task sits in `scheduled` for 20 minutes. Name three likely causes.
3. Local vs Celery vs Kubernetes executor: one strength and one weakness each.
4. What happens to a deferrable sensor if no triggerer is running?
5. Why does the webserver not need your DAG's Python dependencies to render it?
6. Why is the Fernet key important?

### Answers

1. The DAG processor (in 2.x a scheduler subprocess by default), roughly every
   `min_file_process_interval` (30 s) per file.
2. Pool has no free slots; DAG `max_active_tasks` or global `parallelism` reached;
   `max_active_tis_per_dag` on that task reached (also: `depends_on_past`).
3. Local: no infra / single machine. Celery: low start latency / needs broker and
   shared worker image. Kubernetes: per-task isolation and scale-to-zero / pod
   startup overhead per task.
4. It stays in `deferred` forever (until a timeout), because nothing runs its trigger.
5. It renders the **serialised** DAG stored in the DB; it never imports DAG files.
6. It encrypts Connection passwords/extras (and Variables) in the metadata DB; without
   it, anyone with DB read access sees secrets in plain text.
