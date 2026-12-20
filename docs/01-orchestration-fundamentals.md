# 01 - Orchestration Fundamentals: What, Why, and When

> Reading time: ~20 minutes. No prior Airflow knowledge assumed.
> Code references: `src/ecom_pipeline/pipeline.py`, `dags/ecom_daily_ingest.py`.

## 1. The problem orchestration solves

Imagine the data team at **Nimbus Mart**, the fictional online retailer in this repo.
Every night three things must happen:

1. The order system exports yesterday's orders as a CSV.
2. The payment provider exports yesterday's payment events.
3. An exchange-rate API publishes yesterday's FX rates.

Then the team must clean the orders, join them to payments, convert every amount to
US dollars, check the result, load it into the warehouse, build a sales report and
alert someone if revenue looks wrong.

You could write this as one Python script and run it with `cron` at 02:00. Many
teams start exactly there. Look at `src/ecom_pipeline/pipeline.py`: it *is* that
script. It works. So why do we need anything more?

Because sooner or later, every one of these questions shows up:

| Question | What the script does today |
|---|---|
| The payments file arrived at 03:10, not 02:00 | Crashes, or loads half the data |
| The FX API returned HTTP 503 once | Crashes; nobody retries |
| We fixed a bug; reprocess the last 90 days | Someone writes a bash loop at midnight |
| Which step failed last Tuesday, and why? | grep through a cron log, if it exists |
| Can country transforms run in parallel? | Not without writing a job scheduler |
| Reporting must start after loading finishes | Guess a later cron time and hope |
| The job hangs forever on a network call | It hangs forever |
| Who gets paged? | Whoever notices the dashboard is stale |

**Orchestration** is the discipline (and the tooling) that answers these questions
systematically. An orchestrator does not transform data itself. It decides **what
runs, when, in which order, with which inputs, how many times, and what happens when
it fails**, and it keeps a durable record of all of it.

## 2. Core vocabulary

- **Task** - one unit of work, ideally idempotent: "transform country DE for
  2026-01-05". In Airflow, a task is an instance of an *operator*.
- **Dependency** - "B may start only after A succeeded". Dependencies form a graph.
- **DAG (Directed Acyclic Graph)** - tasks plus dependencies, with no cycles. Acyclic
  matters: a cycle (A needs B, B needs A) can never start.
- **Schedule** - when a new run of the DAG should be created: a cron expression, a
  fixed interval, an event (a dataset was updated), or nothing (manual only).
- **Run** - one execution of the whole DAG for one *data interval* (for example "the
  orders of 5 January"). Each task in it becomes a **task instance** with its own
  state, retries and logs.
- **State** - queued, running, success, failed, skipped, up_for_retry,
  up_for_reschedule, deferred... The orchestrator persists all of them.

```
           +------------------+
           | wait_for_orders  |---+
           +------------------+   |    +-----------+    +-----------+
           +------------------+   +--->|   stage   |--->| transform |--> ...
           | wait_for_payments|---+    +-----------+    | (x7 ctry) |
           +------------------+   |                     +-----------+
           +------------------+   |
           | fetch_fx_rates   |---+
           +------------------+
     DAG = nodes (tasks) + directed edges (dependencies), no cycles
```

## 3. Orchestration vs cron

`cron` is a *time-based trigger*. It is excellent at "run this command at 02:00".
It knows nothing else.

| Capability | cron | Orchestrator (Airflow) |
|---|---|---|
| Dependencies between steps | No | Yes, as a graph |
| Retries with backoff | No | Per task |
| Wait for a file / an event | No | Sensors, datasets |
| Backfill a date range | Manual loop | Built-in, per interval |
| History, logs, durations | Local log file | Metadata DB + UI |
| Parallelism + limits | No | Executors, pools |
| Alerting on failure | MAILTO, maybe | Callbacks, SLAs |
| Knows *which data* a run covers | No | Data interval |

The last row is the subtle one, and it is the most important idea in this repo. A
cron job knows only "it is 02:00 now". An orchestrator knows "this run is
responsible for the interval `[2026-01-05 00:00, 2026-01-06 00:00)`". That is what
makes retries, reruns and backfills safe (see doc 03).

**When cron is still fine:** a single, independent, idempotent command, where a
missed run is harmless and nobody needs history. Rotating a log file, for example.

## 4. Orchestration vs streaming

People sometimes ask "why not just use Kafka/Flink?" Streaming and orchestration
solve different problems:

| | Batch orchestration | Stream processing |
|---|---|---|
| Unit of work | A bounded interval (a day, an hour) | An unbounded event stream |
| Latency | Minutes to hours | Milliseconds to seconds |
| Typical tools | Airflow, Dagster, Prefect, Argo | Kafka Streams, Flink, Spark SS |
| Reprocessing | Re-run an interval | Replay from an offset |
| Good for | Daily finance, ML training, reports | Fraud, alerting, live dashboards |
| State | Mostly in storage between runs | Long-lived, in the processor |

Key point: **Airflow is not a streaming engine and should not run tasks every few
seconds.** Scheduling overhead is seconds per task, and the scheduler is designed
for thousands, not millions, of task instances per day. Real architectures use both:
Flink computes real-time fraud scores, while Airflow orchestrates the nightly
reconciliation, the model retraining and the compaction of the streaming tables.

Rules of thumb:

- Needed latency under ~1 minute -> streaming.
- Data arrives as complete files or snapshots, or the business thinks in days or
  hours -> batch orchestration.
- Need both? Streaming for the hot path, orchestration for the batch/maintenance
  path (often called a *lambda* or *kappa*-style architecture).

## 5. What an orchestrator should and should not do

A lesson senior engineers learn the hard way: **keep the orchestrator thin**.

Should do:

- scheduling, dependencies, retries, timeouts, concurrency limits;
- passing *small* metadata between tasks (a row count, a file path);
- triggering work in the systems that are good at it: a SQL warehouse, Spark, dbt,
  a Kubernetes pod, an API.

Should not do:

- move gigabytes through its own memory (e.g. return a DataFrame from a task);
- contain business logic that can only be tested by running the orchestrator;
- be the only place where credentials or configuration live.

This repo follows that split strictly:

```
 src/ecom_pipeline/        <- WHAT runs  (plain Python, unit-tested, no Airflow)
 plugins/ecom_airflow/     <- HOW Airflow talks to it (hook, operator, defaults)
 dags/                     <- WHEN and IN WHAT ORDER (thin wrappers)
```

Open `dags/ecom_daily_ingest.py` and notice that every task body is two or three
lines calling into `ecom_pipeline`. The test suite in `tests/` exercises the logic
without Airflow installed; only `tests/dags/` needs Airflow.

## 6. Idempotency and determinism (preview)

Two properties make orchestration safe. Doc 03 goes deep; here is the intuition.

- **Idempotent**: running a task once or N times leaves the system in the same
  state. Loading 2026-01-05 twice must not double the revenue. This repo achieves
  it with *delete-partition-then-insert in one transaction*
  (`src/ecom_pipeline/warehouse.py`) and *overwrite whole files atomically*
  (`src/ecom_pipeline/io.py`).
- **Deterministic**: the same inputs produce the same outputs. A task must not
  decide what to process from the wall clock (`datetime.now()`), and must sort its
  output. This repo derives everything from `data_interval_start`.

Together they give you the superpower of orchestration: **when in doubt, re-run**.
A failed run, a bug fix or a late file is handled by clearing tasks and letting them
run again, rather than by writing one-off repair scripts.

## 7. A tour of the pipeline in this repo

```
 upstream exports            mock FX API (HTTP)
 orders/ payments/ CSV       /v1/fx-rates?date=
        |                          |
        v                          v
 +-------------- ecom_daily_ingest (producer, @daily) ----------------+
 | extract: FileSensor x2 (reschedule)  +  FxRatesToLandingOperator   |
 | stage_partition  ->  transform_country.expand(country=[...])       |
 | quality_gate (write-audit-publish)  ->  load_partition (pool=1)    |
 +-------------------------------|------------------------------------+
                                 | Dataset event: duckdb://warehouse/...
                                 v
 +-------------- ecom_daily_reporting (consumer, data-aware) ----------+
 | resolve_partitions -> build_report.expand(...) -> branch: alert?    |
 +--------------------------------------------------------------------+
 ecom_maintenance (@weekly): retention cleanup, ShortCircuit, CHECKPOINT
```

Each block teaches a feature:

| Feature | Where | Doc |
|---|---|---|
| Sensors, reschedule mode | `extract.wait_for_*` | 05 |
| Custom hook + operator | `plugins/ecom_airflow/` | 04 |
| TaskFlow + XCom | `stage_partition` | 04 |
| Dynamic task mapping | `transform.transform_country` | 05 |
| Data-quality gate | `quality_gate` | 06 |
| Pools, concurrency | `load.load_partition` | 06 |
| Datasets | `FACT_ORDERS` | 05 |
| Branching, trigger rules | `route_alerts`, `done` | 04 |
| Callbacks, SLAs | `ecom_pipeline/alerting.py` | 06 |

## 8. Common pitfalls when teams adopt an orchestrator

1. **Lifting and shifting the cron script into one giant task.** You get a UI but
   none of the benefits: no partial retries, no parallelism, no visibility. Split
   along natural boundaries (extract / transform / check / load), but not into
   hundreds of tiny tasks either: each task costs scheduling overhead.
2. **Using "now" instead of the data interval.** Backfills silently process today's
   data 90 times.
3. **Treating the orchestrator as a compute engine.** Pandas on 50 GB inside a worker
   ends in out-of-memory kills. Push heavy compute to the warehouse or Spark.
4. **No ownership metadata.** Tags, owners, docs and alert routing are what make a
   platform with 500 DAGs operable.
5. **Testing only in production.** DAG integrity tests take seconds (see doc 07).

## 9. Worked example: what "re-run" means

Suppose the payments export for 2026-01-05 was wrong and the provider re-sent it at
11:00. With cron, you would have to work out which tables to delete and which
scripts to run with which arguments. With this repo:

```bash
# re-run the whole day: every task is idempotent, so this is safe
airflow tasks clear ecom_daily_ingest -s 2026-01-05 -e 2026-01-05 --yes
```

Airflow re-runs the run for that interval. The transform overwrites its Parquet
files, the load deletes and re-inserts the partition in one transaction, the Dataset
event fires, and the reporting DAG rebuilds the 5 January report. No manual SQL.

## 10. Check yourself

1. Name three things an orchestrator gives you that cron does not.
2. Why is "the run knows which data interval it covers" more important than "the
   run knows what time it is"?
3. A team wants sub-second fraud alerts. Airflow or Flink? Why?
4. What does "keep the orchestrator thin" mean, concretely, in this repo?
5. Give one reason a single 2-hour "do_everything" task is an anti-pattern.
6. Define idempotent and deterministic in one sentence each.

### Answers

1. Dependency graphs, retries with backoff, sensors/event triggers, backfills over
   intervals, a history of every run, parallelism with limits, alerting (any three).
2. Reruns and backfills happen at arbitrary later times; only the data interval
   tells a task *which* data to process, so results do not depend on when it runs.
3. Flink (or another stream processor): Airflow schedules in seconds-to-minutes and
   is built for bounded batches, not continuous low-latency events.
4. Business logic lives in `src/ecom_pipeline` (no Airflow import, unit-tested);
   DAG files only declare schedule, order, retries and resources.
5. Any failure restarts two hours of work, there is no parallelism, and the UI shows
   nothing about which step broke (also: one huge memory footprint).
6. Idempotent: running it once or many times leaves the same end state.
   Deterministic: the same inputs always produce the same outputs.
