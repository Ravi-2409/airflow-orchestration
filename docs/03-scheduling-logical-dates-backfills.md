# 03 - Scheduling, Logical Dates, Data Intervals, Idempotency and Backfills

> Reading time: ~25 minutes. The most important doc in this repo for interviews.
> Code references: `src/ecom_pipeline/partitions.py`, `src/ecom_pipeline/warehouse.py`,
> `src/ecom_pipeline/io.py`, `dags/ecom_daily_ingest.py`.

## 1. The question every batch run must answer

"Which data am I responsible for?"

A daily job that runs at 00:05 on 6 January should process **5 January**. A retry
at 09:00 should still process 5 January. A backfill run next month for the same day
should *also* process 5 January, and produce the same result. Airflow encodes the
answer in every DAG run as a **data interval**.

## 2. Data interval and logical date

For a schedule like `@daily` (cron `0 0 * * *`), Airflow cuts time into intervals:

```
   Jan 4 00:00        Jan 5 00:00        Jan 6 00:00        Jan 7 00:00
       |------------------|------------------|------------------|
            interval A          interval B          interval C

 Run for interval B:
   data_interval_start = 2026-01-05T00:00Z
   data_interval_end   = 2026-01-06T00:00Z
   logical_date        = 2026-01-05T00:00Z   (= data_interval_start here)
   actually starts at  ~ 2026-01-06T00:00Z   (after the interval has ENDED)
```

Two facts confuse almost everyone at first:

1. **A run starts after its interval ends.** The run "for 5 January" starts on
   6 January, because only then is 5 January's data complete. A DAG with
   `start_date=2026-01-01` and `@daily` gets its first run on 2 January.
2. **`logical_date` is a label, not the time the run happened.** Historically it was
   called `execution_date`, which suggested "when it executes" and caused a decade
   of confusion. It was renamed to `logical_date` in 2.2 and the old name was
   removed in Airflow 3.

### Template variables you will use

| Variable | Example for interval B |
|---|---|
| `data_interval_start` | 2026-01-05T00:00:00+00:00 |
| `data_interval_end` | 2026-01-06T00:00:00+00:00 |
| `ds` | 2026-01-05 (logical date, `YYYY-MM-DD`) |
| `ds_nodash` | 20260105 |
| `{{ data_interval_start \| ds }}` | 2026-01-05 |
| `run_id` | scheduled__2026-01-05T00:00:00+00:00 |

### Why this repo partitions by `data_interval_start`, not `ds`

For scheduled cron runs they are equal. They diverge in two important cases:

- **Manual triggers.** In Airflow 2.x, `airflow dags trigger -e 2026-01-05` on a
  cron timetable infers the *last complete interval before* that moment, so the run
  covers `[Jan 4, Jan 5)` while its logical date says Jan 5. Code using `ds` would
  load the wrong day.
- **Dataset-triggered runs.** The consumer's interval spans its triggering producer
  runs (section 7); its logical date is just the trigger time.

So the rule is: **derive partitions from the data interval**. In the code:

```python
# dags/ecom_daily_ingest.py
@task(multiple_outputs=True)
def stage_partition(data_interval_start=None) -> dict:
    return stage(SETTINGS, to_partition(data_interval_start))

# templated classic operators use the equivalent Jinja expression
PARTITION_TEMPLATE = "{{ data_interval_start | ds }}"
```

`to_partition` lives in `src/ecom_pipeline/partitions.py` and is unit-tested.

## 3. Timetables and schedules

`schedule=` accepts:

| Value | Meaning |
|---|---|
| `None` | Manual / API-triggered only |
| `"@daily"`, `"0 2 * * *"` | Cron with data intervals (`CronDataIntervalTimetable`) |
| `timedelta(hours=6)` | Fixed-frequency intervals |
| `"@once"`, `"@continuous"` | One run ever / back-to-back runs |
| `[Dataset(...), ...]` | Data-aware: run when datasets update (doc 05) |
| A `Timetable` instance | Custom logic (e.g. business days, trading calendar) |

Two cron flavours exist (`CronTriggerTimetable` since 2.3):

- `CronDataIntervalTimetable` (default for cron strings): each run covers the
  interval *between* two cron ticks and starts at the end of it.
- `CronTriggerTimetable`: fires *at* each tick with a zero-length interval, like
  classic cron; better for "send the report at 08:00 sharp" jobs.

**Time zones:** always give `start_date` an explicit zone
(`pendulum.datetime(2026, 1, 1, tz="UTC")`). With a local zone such as
`Europe/Berlin`, cron schedules follow DST, so an "hourly" interval can be 0 or 2
hours long twice a year. Most data platforms keep pipelines in UTC and convert at
the presentation layer.

## 4. Idempotency: the property that makes everything else safe

> A task is idempotent if running it once or N times, for the same interval,
> leaves the target in the same state.

Why it matters: Airflow **will** run your tasks more than once. Retries, manual
clears, backfills, a worker that died after writing but before reporting success
(the scheduler then retries a task whose side effects already happened).

### Idempotent write patterns

| Pattern | How | Used in this repo |
|---|---|---|
| Delete + insert per partition, one txn | `DELETE WHERE date=?; INSERT ...` | `warehouse.load_partition` |
| Partition overwrite | `INSERT OVERWRITE PARTITION`, Spark dynamic overwrite, BigQuery `WRITE_TRUNCATE` on `table$20260105` | (concept) |
| MERGE / upsert on a natural key | `MERGE INTO t USING s ON key ...` | (concept) |
| Atomic file overwrite | write temp, `os.replace` onto final name | `io.write_parquet`, `fsutil.atomic_write_text` |
| Owner cleans its output first | delete partition dir before writing | `extract.reset_staging` |

### Non-idempotent patterns to avoid

- `INSERT INTO fact SELECT ...` with no delete: every retry duplicates the day.
- Appending to a file or a list in object storage.
- Auto-increment surrogate keys generated during load, used downstream (a re-run
  produces new keys). Prefer natural keys or deterministic hashes.
- Sending an email/Slack/webhook inside a task that also writes data: a retry sends
  it twice. Make side-effect tasks separate, and if they matter, deduplicate with
  an idempotency key.

### Look at the repo's load

```python
# src/ecom_pipeline/warehouse.py (simplified)
con.execute("BEGIN TRANSACTION")
con.execute("DELETE FROM mart.fact_orders WHERE order_date = ?", [ds])
con.execute("INSERT INTO mart.fact_orders SELECT ... FROM incoming")
con.execute("DELETE FROM mart.agg_daily_country WHERE order_date = ?", [ds])
con.execute("INSERT INTO mart.agg_daily_country SELECT ... GROUP BY ...")
con.execute("COMMIT")      # readers see old OR new partition, never half
```

`tests/test_warehouse.py::test_load_is_idempotent` loads the same day three times
and asserts there is one copy; `test_failed_load_rolls_back_and_keeps_old_data`
proves a crash mid-load leaves the previous version intact.

## 5. Determinism

> Same input -> same output, byte for byte if possible.

Sources of non-determinism and the fix applied here:

| Source | Fix in this repo |
|---|---|
| `datetime.now()` to pick the day | Partition from `data_interval_start` |
| Unordered output | `sort_values("order_id", kind="mergesort")` |
| Duplicate resolution "first seen" | `dedupe_latest` sorts by key + `updated_at` |
| Random seeds per process (`hash()`) | `seed_for()` uses SHA-256 of the date |
| Reference data that changes | FX rates landed to a file once, then re-read |
| Retention relative to wall clock | `retention --as-of {{ data_interval_end }}` |

The last two deserve a comment. **Land raw API responses** (`extract/fetch_fx_rates`
writes `landing/fx_rates/dt=.../rates.json`): when you re-run the transform a month
later, it reads the rates of that day rather than calling the API again and getting
today's rates. And maintenance jobs compute cutoffs from the logical date so that a
re-run deletes the same partitions it would have deleted originally.

## 6. Catchup and backfill

### Catchup

When a DAG is unpaused, the scheduler looks at the intervals between `start_date`
(or the last run) and now.

- `catchup=True` (2.x default): create a run for **every** missed interval. A DAG
  with `start_date` one year ago gets 365 runs immediately, limited by
  `max_active_runs`.
- `catchup=False`: create only the **latest** complete interval.

This repo sets `catchup=False` on purpose and loads history explicitly with
backfill, which is easier to control and to explain in a change request. Use
`catchup=True` when every interval *must* exist and the DAG is designed for it
(for example, hourly partitions that downstream consumers rely on).

### Backfill (Airflow 2.x CLI)

```bash
# Load 14 days of history (runs inside the scheduler container here)
docker compose exec airflow-scheduler \
  airflow dags backfill --start-date 2026-01-01 --end-date 2026-01-14 ecom_daily_ingest

# Useful flags
#   --reset-dagruns       clear existing runs in the range and re-run them
#   --rerun-failed-tasks  re-run only failed tasks of existing runs
#   --run-backwards       newest first (useful when recent data matters most)
#   -t REGEX              only tasks matching the regex (+ their deps with -i off)
#   --dry-run             print what would run
```

Facts that matter in production (2.x):

- `airflow dags backfill` runs a **BackfillJob in your CLI process**. Close the
  terminal and the backfill stops. Run it in `tmux`, a K8s Job, or trigger via API.
- It respects `max_active_runs`, pools and concurrency limits, which is why
  `ecom_daily_ingest` has `max_active_runs=3` and a 1-slot warehouse pool.
- Backfill run ids start with `backfill__`, which you can filter on in the UI.
- Successful backfilled loads **do** emit Dataset events, so the reporting DAG
  reports on the history too (coalesced; see section 7).

Airflow 3 moves backfills into the scheduler:

```bash
airflow backfill create --dag-id ecom_daily_ingest \
  --from-date 2026-01-01 --to-date 2026-01-14 \
  --reprocess-behavior failed --max-active-runs 3
```

### Re-running selectively: `tasks clear`

```bash
# re-run everything for one day
airflow tasks clear ecom_daily_ingest -s 2026-01-05 -e 2026-01-05 --yes
# only the failed tasks of a week
airflow tasks clear ecom_daily_ingest -s 2026-01-01 -e 2026-01-07 --only-failed --yes
# one task and everything downstream of it
airflow tasks clear ecom_daily_ingest -t "^quality_gate$" --downstream \
  -s 2026-01-05 -e 2026-01-05 --yes
```

Clearing resets task instances to `none`; the scheduler re-runs them in the
existing DAG run, so the data interval is unchanged. This is the everyday tool for
"the upstream file was wrong, it has been re-delivered".

### Worked example: load the demo history

```bash
make up                                   # Airflow + Postgres + mock API
make data START=2026-01-01 END=2026-01-14 # landing files + _SUCCESS markers
make backfill START=2026-01-01 END=2026-01-14
```

Expected outcome: 14 successful runs of `ecom_daily_ingest`, one or more
coalesced runs of `ecom_daily_reporting`, reports under
`data/reports/daily_sales/dt=*/report.md`, and an anomaly alert for 2026-01-13
(the simulated UK checkout outage) in the logs of
`alerting.send_anomaly_alert`.

## 7. Intervals of dataset-triggered runs

A DAG with `schedule=[FACT_ORDERS]` has no cron. When the producer's
`load_partition` succeeds, Airflow records a dataset event. If three producer runs
(Jan 3, 4, 5) finish before the consumer starts, the scheduler creates **one**
consumer run whose data interval spans from the earliest triggering run's
`data_interval_start` to the latest one's `data_interval_end`: `[Jan 3, Jan 6)`.

```
 producer runs:  [Jan3,Jan4)  [Jan4,Jan5)  [Jan5,Jan6)
                      \            |            /
                       +-----------+-----------+   (events queued)
                                   v
 consumer run:   data interval = [Jan3, Jan6)  -> report Jan 3, 4 and 5
```

`partitions_for_interval()` turns that into `["2026-01-03", "2026-01-04",
"2026-01-05"]` and the reporting DAG maps over it. This coalescing is a classic
interview question: **dataset scheduling does not guarantee one consumer run per
producer run.** Design consumers to process a range.

## 8. `depends_on_past` and ordering between runs

By default runs are independent: Jan 6 can succeed while Jan 5 failed. If your
logic needs the previous day (for example, a cumulative snapshot or SCD type 2),
set `depends_on_past=True` on the task (it then waits until the same task in the
previous run succeeded) and consider `max_active_runs=1`. This repo does not need it:
each day is self-contained, which is exactly why backfills can run three days in
parallel. *Designing partitions to be independent is a scalability decision.*

## 9. Common pitfalls

1. `start_date=datetime.now()` or `days_ago(1)`: the start moves every parse, so the
   scheduler may never create a run. Use a fixed date (enforced by
   `tests/test_dag_static.py`).
2. Changing `start_date` or the schedule of a live DAG: Airflow treats runs as
   keyed by logical date; you can create gaps or duplicate intervals. Prefer a new
   `dag_id` for incompatible changes.
3. Using `ds` in a dataset-triggered or manually triggered DAG.
4. Loading with `INSERT` only. The first retry doubles your revenue.
5. Running a 365-day backfill with `max_active_runs=16` against a small warehouse.
6. Forgetting late-arriving data: decide whether day D is closed at D+1 00:00 or
   whether you re-process D at D+3 (a "lookback" window). Some teams schedule a
   second DAG that re-runs the last N partitions nightly.

## 10. Check yourself

1. A `@daily` DAG with `start_date=2026-01-01` is unpaused on 2026-01-10 at noon
   with `catchup=True`. How many runs are created, and what is the last one's
   logical date?
2. Same with `catchup=False`?
3. Why can `ds` and `data_interval_start` differ? Give two cases.
4. Write an idempotent load for one daily partition in SQL.
5. What happens to a 2.x backfill if you close your laptop?
6. Three producer runs finished before the consumer started. How many consumer
   runs? What is its interval?
7. Name three sources of non-determinism in pipelines.

### Answers

1. Nine runs, for logical dates Jan 1 through Jan 9 (Jan 10 is not complete yet).
2. One run: the latest complete interval, logical date Jan 9.
3. Manual triggers (interval inferred as the last complete period, logical date =
   trigger moment) and dataset-triggered runs (interval spans source runs).
4. `BEGIN; DELETE FROM fact WHERE order_date = :ds; INSERT INTO fact SELECT ...
   WHERE order_date = :ds; COMMIT;` (or `MERGE` / partition overwrite).
5. It stops: the 2.x BackfillJob runs in the CLI process. Airflow 3 runs backfills in
   the scheduler.
6. Usually one, with interval from the earliest source `data_interval_start` to the
   latest source `data_interval_end`.
7. Wall-clock time, unordered output, randomness without fixed seeds, calling
   live APIs/reference data during reprocessing, "first row wins" dedup.
