# 09 - Glossary

Alphabetical. Where a term is implemented in this repo, the file is given.

**Airflow 3** - Major release (2025) with an API server, Task SDK, DAG versioning,
Assets, scheduler-run backfills; removes SubDAGs, SLAs and `execution_date`.

**AirflowFailException** - Raising it fails the task immediately without using the
remaining retries. Used for bad data and permanent API errors
(`dags/ecom_daily_ingest.py`, `plugins/ecom_airflow/operators/fx_rates_operator.py`).

**AirflowSkipException** - Raising it marks the task `skipped`.

**Asset** - Airflow 3 name for a Dataset.

**Atomic write** - Write to a temp file then rename onto the target, so readers never
see partial files (`src/ecom_pipeline/fsutil.py`, `io.py`).

**Backfill** - Running a DAG for past intervals. 2.x: `airflow dags backfill`;
3.x: `airflow backfill create`.

**BaseHook / Hook** - Class that turns a Connection into a client for an external
system (`plugins/ecom_airflow/hooks/mock_api_hook.py`).

**BaseOperator / Operator** - Template for a kind of task; instantiated as a task in
a DAG (`FxRatesToLandingOperator`).

**Branching** - Choosing which downstream path runs (`@task.branch`,
`BranchPythonOperator`); non-chosen direct downstream tasks are skipped.

**Callback** - Function Airflow calls on a state change (failure, retry, success, SLA
miss); must be fast and never raise (`src/ecom_pipeline/alerting.py`).

**Catchup** - Whether the scheduler creates runs for all missed intervals since
`start_date` (`catchup=True`) or only the latest (`False`).

**CeleryExecutor** - Executor that sends tasks through a broker (Redis/RabbitMQ) to
long-lived worker processes.

**Coalescing** - Several Dataset events received before a consumer starts produce a
single consumer run whose data interval spans them all.

**Connection** - Stored credentials/endpoint for a system, referenced by `conn_id`;
can come from env vars `AIRFLOW_CONN_<ID>` (`docker-compose.yml`).

**Constraints file** - Official pinned dependency set for an Airflow + Python version;
install with `--constraint` (`Dockerfile`, CI).

**Context** - Dict of runtime information passed to tasks/callbacks: `ti`, `run_id`,
`data_interval_start`, `params`, ...

**Cron** - Unix time-based scheduler; also the expression format Airflow schedules use.

**DAG processor** - Component that parses DAG files and serialises DAGs to the DB.

**DAG run** - One execution of a DAG for one data interval; has a `run_id` and type
(scheduled, manual, backfill, dataset_triggered).

**DAG** - Directed Acyclic Graph of tasks with a schedule and settings.

**DagBag** - Collection of DAGs loaded from a folder; used by integrity tests
(`tests/dags/conftest.py`).

**Data interval** - `[data_interval_start, data_interval_end)`, the period of data a
run is responsible for.

**Data quality gate** - Task that blocks publishing when checks fail
(`src/ecom_pipeline/quality.py`, `quality_gate`).

**Dataset event** - Record created when a task with that dataset in its outlets
succeeds.

**Dataset** - URI that tasks declare as `outlets`; DAGs scheduled on it run after it
is updated (`plugins/ecom_airflow/datasets.py`).

**Deadline Alerts** - Airflow 3.1 replacement for SLAs.

**default_args** - Dict of arguments applied to every task of a DAG
(`plugins/ecom_airflow/defaults.py`).

**Deferrable operator** - Operator that suspends itself (`defer`) and lets the
triggerer wait asynchronously, freeing the worker slot.

**depends_on_past** - Task waits for its previous run's instance to succeed.

**Determinism** - Same inputs produce the same outputs.

**Dynamic task mapping** - Creating N task instances at run time from upstream data
(`.expand()`), see `transform.transform_country`.

**Edge Executor** - Airflow 3 executor that runs tasks on remote/edge machines
through the Task Execution API.

**EmptyOperator** - No-op task for structure (start/end/joins). Formerly
DummyOperator.

**execution_date** - Old name of `logical_date` (removed in Airflow 3).

**execution_timeout** - Maximum duration of one task try.

**Executor** - Pluggable component deciding where tasks run (Local, Celery,
Kubernetes...).

**Fernet key** - Symmetric key encrypting secrets in the metadata DB.

**FileSensor** - Sensor waiting for a path to exist, relative to an `fs` Connection.

**Freshness check** - Monitor that alerts when the newest partition of an output
table is older than expected; complements task-level alerting.

**Idempotency** - Running once or many times gives the same end state.

**Jitter** - Randomness (deterministic per task instance in Airflow) added to
backoff delays so retries do not happen in lockstep.

**KubernetesExecutor** - Executor running each task in its own pod.

**KubernetesPodOperator** - Operator that runs any container image as a pod (works with
any executor).

**LocalExecutor** - Runs tasks as subprocesses on the scheduler host (this repo).

**logical_date** - Label of a DAG run; equals `data_interval_start` for cron schedules.

**Lookback window** - Re-processing the last N partitions every run to absorb
late-arriving data.

**map_index** - Index of a mapped task instance; `-1` for unmapped tasks.

**max_active_runs** - Max concurrent runs of one DAG.

**max_active_tasks** - Max running task instances across all runs of one DAG.

**max_active_tis_per_dag / per_dagrun** - Max concurrent instances of one task.

**Metadata database** - Postgres/MySQL storing all Airflow state.

**MWAA / Cloud Composer / Astronomer** - Managed Airflow offerings on AWS, GCP and
multi-cloud.

**OpenLineage** - Open standard and Airflow provider that emits job and dataset
lineage events to catalogs such as Marquez or DataHub.

**Parallelism** - Global max running task instances per scheduler.

**Params** - Typed, validated run-time parameters of a DAG (`params=`), settable when
triggering manually; available as `params` in templates.

**Partition** - A slice of data keyed by a value such as a date (`dt=2026-01-05`).

**Poke** - One check by a sensor.

**Pool** - Named budget of slots limiting concurrency across DAGs
(`duckdb_warehouse`, `mock_api`).

**priority_weight** - Number used to decide which queued task gets a free slot first;
combined with `weight_rule` (downstream, upstream, absolute).

**Provider** - Package adding operators/hooks for a system
(`apache-airflow-providers-amazon`...).

**Quarantine** - Storing rejected rows with a reason instead of dropping them
(`rejected_orders`).

**Reschedule mode** - Sensor mode that frees the worker slot between pokes.

**run_id** - Unique id of a DAG run, e.g. `scheduled__2026-01-05T00:00:00+00:00`.

**Scheduler** - Component that creates DAG runs and queues ready task instances.

**Secrets backend** - External store (Vault, AWS Secrets Manager...) for Connections
and Variables.

**Sensor** - Operator that waits for a condition.

**Serialized DAG** - JSON representation of a DAG stored in the DB, used by the
webserver.

**Setup/teardown tasks** - 2.7+ tasks that create and always clean up resources.

**ShortCircuitOperator** - Skips all downstream tasks when its callable returns falsy
(`dags/ecom_maintenance.py`).

**SLA** - Airflow 2.x per-task deadline relative to the scheduled time; removed in 3.

**SubDAG** - Deprecated way of nesting DAGs, replaced by TaskGroups, removed in 3.

**Task instance (TI)** - A task in a specific DAG run (and map index), with state.

**Task SDK** - Airflow 3's stable authoring interface (`from airflow.sdk import dag,
task, Asset`), decoupled from Airflow internals.

**Task** - Node of a DAG; an operator instance.

**TaskFlow API** - `@dag`/`@task` decorators that wire XComs and dependencies
implicitly.

**TaskGroup** - UI/naming grouping of tasks (`extract`, `transform`, `load`).

**Template field** - Operator attribute rendered with Jinja before execution.

**Thundering herd** - Many clients retrying at the same moment and overwhelming a
recovering service; prevented with backoff and jitter.

**Timetable** - Object defining a DAG's run schedule and data intervals.

**Trigger rule** - Condition on upstream states for a task to run
(`none_failed_min_one_success` for joins).

**Trigger** - Async coroutine run by the triggerer for a deferred task.

**Triggerer** - Component running triggers in an asyncio loop.

**Upstream / downstream** - Tasks that must finish before (upstream) or that wait on
(downstream) a given task.

**Variable** - Key/value config stored in Airflow or env `AIRFLOW_VAR_<KEY>`
(`ecom_config`).

**Write-audit-publish (WAP)** - Write to staging, audit with checks, publish
atomically only if they pass.

**XCom** - Small values passed between tasks via the metadata DB (or a custom
backend).

**Zombie task** - A task the DB thinks is running but whose process died; detected via
missing heartbeats and failed/retried.

## Check yourself

1. What is the difference between a task and a task instance?
2. What is the difference between `max_active_tasks` and a pool?
3. Which three Airflow 2 concepts were removed in Airflow 3?

### Answers

1. A task is a node defined in the DAG; a task instance is that task in one specific
   DAG run (and map index), with its own state, tries and logs.
2. `max_active_tasks` limits one DAG's running task instances; a pool is a slot budget
   shared by any tasks across all DAGs that reference it.
3. Any three of: SubDAGs, SLAs, `execution_date`, `schedule_interval`, direct
   metadata DB access from tasks.
