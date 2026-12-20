# Interview Prep: Workflow Orchestration with Apache Airflow

> How to use this file: read the 2-minute script aloud until it sounds natural, then
> practise the 10-minute version with a whiteboard. Answer the questions out loud
> *before* reading the model answers. Replace every `[placeholder]` in section 6
> with your own real experience; never claim numbers you cannot defend.

---

## 1. Two-minute walkthrough (spoken, first person)

"This project is a daily e-commerce pipeline orchestrated with Apache Airflow 2. The
scenario is a fictional online retailer that sells in seven countries. Every night
its order system and payment provider export CSV files, and an exchange-rate API
publishes daily FX rates. My pipeline turns that into a clean `fact_orders` table in
US dollars, a daily KPI report, and alerts when revenue looks abnormal.

There are two DAGs connected by a Dataset. The producer, `ecom_daily_ingest`, waits for
the upstream files with sensors in reschedule mode, so they do not hold worker slots,
fetches FX rates through a custom operator and hook, stages the files, and then uses
dynamic task mapping to transform each country in parallel. A data-quality gate
audits the staged data before anything is published, and the load does a
delete-and-insert of the day's partition in one transaction, which makes reruns and
backfills idempotent. When the load succeeds, it emits a Dataset event, and that
triggers the reporting DAG, which builds the report and branches into either an
anomaly alert or an all-clear.

The design decisions I am most proud of are that everything is partitioned by the
run's data interval rather than the wall clock, every write is idempotent, retries
use exponential backoff but data-quality failures fail fast, and a one-slot pool
protects the single-writer warehouse. All the business logic is a plain Python
package with no Airflow imports, so it is unit tested in seconds; the DAGs are thin
wrappers, and CI runs DAG-integrity tests against a real Airflow install with the
official constraints file."

---

## 2. Ten-minute deep dive (with whiteboard cues)

**[0:00-1:00] Context and goal.** "Fictional retailer, seven countries, three daily
sources: orders CSV, payments CSV, FX API. Consumers: finance wants a daily revenue
table in USD by 06:00 UTC, and ops wants an alert when a country's revenue drops
abnormally."

**[1:00-3:00] Architecture.** *Draw this now:*

```
 [orders CSV] [payments CSV]      [FX API]
       \          /                  |
   FileSensor x2 (reschedule)   custom operator (pool mock_api)
             \                      /
              +--> stage_partition (XCom: country list)
                         |
              transform_country.expand(country)  x7, max 4 at once
                         |
                 quality_gate (WAP audit)
                         |
     load_partition: DELETE+INSERT in 1 txn (pool duckdb_warehouse=1)
                         |  outlets=[FACT_ORDERS]
          ========== Dataset event ==========
                         |
 ecom_daily_reporting: resolve interval -> build_report.expand(day)
                -> branch: send_anomaly_alert | all_clear -> done
```

"Two DAGs, loosely coupled through a Dataset URI. Metadata DB is Postgres; executor
is LocalExecutor in Docker Compose; the warehouse is a DuckDB file to keep it local,
but it stands in for Snowflake or BigQuery."

**[3:00-5:00] Data flow and partitions.** "Each run covers
`[data_interval_start, data_interval_end)`. I derive the partition key from
`data_interval_start`, not from `ds` or now(), because manual and dataset-triggered
runs have logical dates that do not match the data. Landing is bronze: raw CSVs
plus `_SUCCESS` markers. Staging is Parquet, one file per country. Bad rows are
quarantined with a reason. FX responses are landed to a file, so re-running a
transform months later uses that day's rates, not today's."

**[5:00-7:00] Key decisions.** "One: idempotency through partition-scoped
delete-insert in a single transaction; I have a test that loads the same day three
times and one that proves a failed load rolls back. Two: reschedule-mode sensors on
`_SUCCESS` markers to avoid slot starvation and half-written files. Three: dynamic
task mapping over countries discovered at run time, so a new country needs no code
change, with `max_active_tis_per_dag` for memory. Four: XCom carries only metadata,
like counts and country codes. Five: an error taxonomy: transient errors retry with
exponential backoff, permanent ones raise `AirflowFailException` so we do not burn
retries. Six: a one-slot pool because DuckDB allows one writer; in production the
pool would protect warehouse concurrency."

**[7:00-8:30] Failures handled.** "Late files: the sensor waits up to six hours,
then fails and alerts. Flaky API: five retries with backoff, and a pool limits
concurrency during backfills. Bad data: the gate blocks the publish; the previous
version of the partition stays. Worker crash mid-load: the transaction rolls back
and the retry reloads cleanly. Stale outputs: the staging step deletes the partition
area before the mapped tasks write. Coalesced dataset events: the reporting DAG
processes every day in its interval."

**[8:30-10:00] At scale.** "At 100x I would move storage to S3 and a real warehouse,
run transforms in Spark or as warehouse SQL triggered from Airflow, switch to
Celery with KEDA or the KubernetesExecutor, use deferrable operators for long
remote jobs, a secrets backend, remote logging, OpenLineage, and freshness
monitoring on the output tables. I would deploy with the official Helm chart or a
managed service like MWAA, Cloud Composer or Astronomer, depending on the cloud."

---

## 3. Design decisions and trade-offs

| Decision | Chosen | Alternatives | Alternative wins when |
|---|---|---|---|
| Partition key | `data_interval_start` | `ds`, `now()` | Never `now()`; `ds` ok for pure cron DAGs |
| Load pattern | DELETE+INSERT in txn | MERGE, partition overwrite | MERGE for late updates by key; overwrite in Spark/BQ |
| DAG coupling | Dataset | ExternalTaskSensor, TriggerDagRun | Strict 1:1 run pairing needed |
| Fan-out | Mapping by country | Static tasks, Spark job | Spark when per-key work is huge |
| Sensor mode | Reschedule | Poke, deferrable | Deferrable with many/long waits |
| Retries | Backoff + fail-fast | Fixed retries | Fixed for cheap idempotent local ops |
| DQ | Custom gate (WAP) | GE, Soda, dbt tests | Many tables, shared rule library |
| Warehouse | DuckDB (local) | Postgres, Snowflake | Any multi-user / production use |
| Executor | Local | Celery, Kubernetes | More than one machine of load |
| Config | Env Vars/Conns | Metadata DB, secrets backend | Secrets backend in any shared env |
| Catchup | False + explicit backfill | True | Every interval must exist automatically |

Expanded reasoning for the four that interviewers probe most:

1. **Delete+insert vs MERGE.** Daily snapshots of a day's orders are naturally
   partition-scoped: the whole day is recomputed from its inputs, so replacing the
   partition is simplest and fully deterministic. MERGE wins when corrections arrive
   for old keys in new files (CDC, late updates), or the table is not partitioned by
   the processing unit. Partition overwrite (`INSERT OVERWRITE`, BigQuery partition
   decorators, Spark dynamic overwrite) is the same idea at scale, often cheaper.
2. **Datasets vs ExternalTaskSensor.** Datasets avoid polling and logical-date
   alignment and let other teams subscribe without touching the producer. The cost:
   coalescing (no guaranteed 1:1) and no notion of *which* partition changed unless
   you add event metadata. ExternalTaskSensor wins when you need the consumer run for
   day D to wait for exactly the producer run for day D.
3. **Mapping vs a single Spark job.** Mapping gives per-country retries, visibility and
   parallelism for a handful of keys. At thousands of keys or large data, push the
   loop into Spark/warehouse and keep one task, because scheduler overhead per task
   instance dominates.
4. **Fail fast on DQ.** Retrying a deterministic check on the same data gives the same
   answer; failing immediately gets a human involved sooner and keeps the old
   partition intact.

---

## 4. Tough questions with model answers

### 4.1 Fundamentals

**Q1. What is the difference between `logical_date` and when a DAG run actually
runs?**
A. The logical date labels the run; for cron schedules it equals
`data_interval_start`. The run is created *after* `data_interval_end`, because only
then is the interval's data complete. So the run for 5 January starts around
00:00 on 6 January. Retries and backfills run much later but keep the same interval.
*Follow-up: "So what does `ds` mean in a dataset-triggered DAG?"* The date part of the
run's logical date, i.e. roughly the trigger time; that is why I use the data
interval, which for dataset runs spans the triggering producer runs.

**Q2. Explain the scheduler, executor, worker, triggerer and metadata DB in one
minute.**
A. The DAG processor parses files and stores serialised DAGs. The scheduler creates
DAG runs, evaluates dependencies and limits, and queues task instances to the
executor. The executor decides where they run: subprocesses for Local, a Celery queue,
or a pod per task for Kubernetes. Workers execute tasks and write state to the
metadata DB, which is the single source of truth. The triggerer runs async triggers
for deferred tasks so they do not hold worker slots.

**Q3. What is idempotency and how do you achieve it in Airflow?**
A. Running a task once or many times for the same interval leaves the same state.
Airflow will re-run tasks (retries, clears, backfills, zombie recovery), so it is
mandatory. Techniques: partition-scoped delete+insert in one transaction, partition
overwrite, MERGE on natural keys, atomic file overwrite, owners cleaning their output
area first, and separating side effects like notifications from data writes.

**Q4. Poke vs reschedule vs deferrable?**
A. Poke holds a worker slot for the whole wait; fine for seconds. Reschedule releases
the slot between pokes; good for minutes to hours, no extra component. Deferrable
hands the wait to the triggerer's asyncio loop; best for many long waits or long
remote jobs, needs a triggerer. Poke-mode sensors with long waits cause slot
starvation and even deadlocks.

**Q5. What should and should not go in XCom?**
A. Small, JSON-serialisable metadata: counts, paths, ids, short lists. Not datasets.
XComs live in the metadata DB, so big values bloat it and slow the UI and scheduler;
MySQL even caps a value at 64 KB. Large data goes to object storage or the warehouse;
XCom carries the pointer. A custom XCom backend can offload to S3 but is not a
licence to pass big data.

**Q6. What is top-level code and why is it dangerous?**
A. Code at module level of a DAG file runs on every parse, roughly every 30 seconds per
file, in the DAG processor. A `Variable.get`, a DB query or an API call there
multiplies into constant load, slows parsing, and can cause import timeouts that make
DAGs vanish. Heavy imports have the same effect. Move them into tasks; reading env
vars is fine.

**Q7. Catchup vs backfill?**
A. Catchup is automatic: when unpaused, the scheduler creates runs for all missed
intervals since `start_date` (or the last run). Backfill is explicit: you run a date
range on demand, with options like reset or rerun-failed. I prefer `catchup=False`
plus explicit backfills for controlled history loads.

### 4.2 This project's design

**Q8. Why derive the partition from `data_interval_start` instead of `ds`?**
A. For scheduled cron runs they are identical, but for manual triggers in 2.x the run
covers the last complete interval before the trigger time, so `ds` points at the next
day, and for dataset-triggered runs the logical date is the trigger time while the
interval spans the source runs. The interval is the only value that always describes
the data.

**Q9. Walk me through what happens if the warehouse load crashes halfway.**
A. The delete and insert are in one transaction, so the crash rolls back and the
previous version of the partition is intact; readers never see half a day. Airflow
marks the try failed and retries with backoff. The retry repeats the delete+insert
and converges to the correct state. I have a test that forces a NOT NULL violation
mid-load and asserts the old rows are still there.

**Q10. Why a pool with one slot?**
A. DuckDB allows only one writer process per database file. Without the pool, a
14-day backfill with three active runs would try to load concurrently and fail with
lock errors. The pool turns that constraint into explicit scheduling, visible in the
UI, and it is shared across DAGs, so the reporting and maintenance DAGs queue behind
the loads too. In production, the same tool expresses "max 10 concurrent queries on
the Snowflake ETL warehouse".
*Follow-up: "Isn't that a bottleneck?"* Yes, deliberately; loads take seconds. If it
became one, the fix is a warehouse with concurrent writes, not more slots.

**Q11. Why dynamic task mapping over countries rather than one task?**
A. Countries are discovered at run time, so a new market needs no code change; each
country gets its own retries, logs and duration; and they run in parallel, capped by
`max_active_tis_per_dag=4`. The trade-off is scheduler overhead per task instance,
which is irrelevant for seven but would matter for thousands; then I would batch or
move the loop into Spark.

**Q12. How does the reporting DAG know which days to report on?**
A. It is scheduled on the `FACT_ORDERS` Dataset. Dataset events coalesce: if three
producer runs finish before the consumer starts, there is one consumer run whose data
interval spans all three. `resolve_partitions` expands the interval into days and the
report task is mapped over them, so no day is skipped.

**Q13. How do you handle bad data?**
A. Two levels. Row level: cleaning quarantines invalid rows with a reason (missing
customer, invalid amount, unknown currency, out-of-partition) instead of dropping
them silently. Partition level: a write-audit-publish gate runs error and warning
checks; errors such as duplicate keys or a reject ratio above 5% raise
`AirflowFailException`, so nothing is published and on-call is alerted immediately;
warnings are logged. Thresholds come from a Variable, so they can be tuned without a
deploy.

**Q14. Why did you write a custom operator for the FX API instead of a `@task`?**
A. To show the reusable pattern: when many DAGs need "call API for date D and land the
raw response", an operator gives it typed parameters, templated fields and one
place for error handling. The hook keeps credentials in a Connection. For one-off
glue I would use `@task`. The HTTP logic itself is a plain client tested without
Airflow.

**Q15. Why land the FX response instead of passing it through XCom?**
A. Determinism and decoupling: re-running the transform later reads the rates of that
day, not today's, and extraction can be retried independently of transformation. It
also keeps XCom small and gives an audit trail of what the API returned.

### 4.3 Debugging and failure scenarios

**Q16. The DAG is 3x slower today. What do you do?**
A. First locate the time: the Gantt view and task durations. If tasks sat in
`queued`/`scheduled`, it is capacity: pool slots, `parallelism`, worker count, a
backfill competing for the same pool, or many DAGs on the same cron minute. If
`running` got longer, compare input volume (row counts in XCom/audit table), upstream
system latency, query plans or warehouse queueing, retries hidden inside a try,
and data skew in one mapped country. If sensors took longer, the upstream was late.
Then fix the actual bottleneck and add a duration alert.
*Follow-up: "Only one mapped task is slow."* Data skew for that key (e.g. a sale in
one country); check its row count and split the key or salt it.

**Q17. A DAG disappeared from the UI after a deploy.**
A. Almost always an import error: `airflow dags list-import-errors` or the banner in
the UI. Typical causes: a missing package in the image, a syntax error, an invalid
operator argument, or a parse timeout from top-level code. Prevention: DAG integrity
tests in CI, which is exactly what `tests/dags/test_dag_integrity.py` does.

**Q18. Tasks are stuck in `queued`.**
A. The scheduler handed them to the executor but nothing picked them up: Celery
workers down or not listening to that queue, K8s pods pending (quota, node capacity,
image pull errors), or the executor's own slots exhausted. Check worker logs and
`kubectl describe pod`. Stuck in `scheduled` instead points to pools and concurrency
limits.

**Q19. The upstream file arrived with wrong data and was re-delivered. What do you do?**
A. Because every task is idempotent and partitioned by interval: `airflow tasks clear
ecom_daily_ingest -s D -e D` (or clear from the UI). The run reprocesses D, replaces
the partition atomically, emits a new Dataset event, and the report for D is rebuilt.
No manual SQL. I would also check whether consumers need to be notified of the
correction.

**Q20. The FX API is down for three hours.**
A. `fetch_fx_rates` retries five times with exponential backoff capped at 15 minutes,
which covers roughly an hour; then it fails and alerts, and the rest of the run waits
(downstream is upstream_failed). When the API is back, I clear the failed task and
the run continues. If this happens often, options are: a longer retry budget or a
deferrable wait, a fallback to the previous day's rates flagged as provisional, or
a second provider. The pool keeps a backfill from hammering the API when it recovers.

**Q21. The quality gate fails at 02:00 because the reject ratio is 7%.**
A. Nothing was published, and yesterday's data is still correct. I inspect
`rejected_orders` grouped by `reject_reason`: if it is an upstream bug, I contact the
owner and re-run after the fix; if it is a legitimate new pattern (a new currency),
I fix the cleaning code, deploy, and clear the run. If the business needs the numbers
now, I can temporarily raise `max_reject_ratio` in the `ecom_config` Variable with
sign-off, and lower it again after.

**Q22. A backfill of one year is overloading the warehouse.**
A. Limit it: `max_active_runs` on the DAG, the warehouse pool slots, run it off-peak,
and in batches of a month. Use `--run-backwards` if recent data matters most. In
Airflow 2, run the CLI backfill somewhere durable (tmux, a K8s Job) because it lives
in the CLI process; in Airflow 3 use `airflow backfill create` with its own
max-active-runs.

### 4.4 Scale scenarios

**Q23. Data volume grows 10x. What changes?**
A. Pandas on a worker stops being comfortable. I move staging to object storage and
push transforms into the warehouse (SQL or dbt models triggered from Airflow) or
Spark; Airflow tasks become submit-and-wait, ideally deferrable. Partition files by
country and hour if needed. The DAG shape stays the same because logic is behind
package boundaries.

**Q24. 100x data and 50 more DAGs from other teams. What changes in the platform?**
A. Executor: Celery with KEDA autoscaling or Kubernetes (or multiple executors in
2.10+), managed Postgres with PgBouncer, two schedulers and two triggerers for HA,
remote logging, a secrets backend, StatsD/OTel metrics with alerts on scheduler
heartbeat and queue depth, `airflow db clean` as a maintenance job, standardised
default_args and a shared operator package, CI templates with integrity tests, and
ownership via tags and on-call routing. Probably a managed service or the Helm chart,
and Terraform for the infrastructure.

**Q25. You need hourly instead of daily. What breaks?**
A. Partitions become hourly (`dt=.../hr=...`), the schedule becomes `@hourly`, and 24x
more runs mean scheduler overhead and warehouse load per run matter more. Late data
per hour is more common, so I would add a lookback re-run of the last N hours. DQ
thresholds must be adapted (small hours are noisy). If the business really wants
minutes, I would argue for streaming instead of tighter batch.

**Q26. 10,000 countries/stores instead of 7. Is mapping still OK?**
A. No: `max_map_length` defaults to 1024 and each mapped instance costs scheduler work
and DB rows. I would map over batches (say 50 batches of 200 stores), or run one
Spark job that partitions by store, keeping Airflow responsible for orchestration
rather than for the loop.

### 4.5 Follow-up probes

**Q27. How would you guarantee that the report for day D is only produced after the
load for day D, exactly once?**
A. With Datasets you get "after", not "exactly once per day". Options: make the
report idempotent per day (it is: files overwritten per partition) so duplicates do
not matter; pass the partition in dataset event metadata (2.10+ `outlet_events`
extras) and read `triggering_dataset_events`; or use `ExternalTaskSensor` /
`TriggerDagRunOperator` with an explicit `conf` if strict pairing is required.

**Q28. How do you test a DAG?**
A. Pyramid: unit tests for pure logic without Airflow; integration tests for loads
(idempotency, rollback); operator tests against local fakes; DagBag integrity tests in
CI for imports, cycles, conventions, wiring and parse time; and `dag.test()` for an
end-to-end run in an IDE or staging. Static AST checks catch top-level `Variable.get`.

**Q29. How are secrets handled?**
A. Locally via `AIRFLOW_CONN_*` env vars with placeholders and a `.env` not in git;
in production a secrets backend (Vault, AWS Secrets Manager, GCP Secret Manager), a
Fernet key for anything stored in the DB, and least-privilege IAM roles per
environment. DAG code only references `conn_id`s.

**Q30. What would you change for Airflow 3?**
A. Import from `airflow.sdk`, rename Datasets to Assets, replace the SLA with a
Deadline Alert or an external freshness check, use `airflow backfill create`, remove
any direct metadata-DB access from tasks, and check `logical_date` handling since it
can be None for some runs. The business logic package would not change.

---

## 5. Mini system design: multi-region e-commerce analytics orchestration

**Prompt.** 40 countries, 3 regions, orders/payments/inventory/clickstream sources,
finance needs daily revenue by 05:00 local time per region, marketing wants hourly
funnel metrics, data scientists retrain a demand model weekly.

**Requirements**
- Functional: daily finance marts per region, hourly funnel tables, weekly model
  retrain + batch scoring, backfills, data-quality gates, lineage.
- Non-functional: idempotent reruns; finance SLA 05:00 local; 99.9% success of
  scheduled runs; cost visibility per team; secure credentials; auditability.

**Estimates (state assumptions aloud)**
- Orders: 5M/day total -> ~2 GB/day raw; clickstream 2B events/day -> ~1 TB/day.
- DAGs: ~150; task instances: ~60k/day (hourly DAGs dominate). Peak ~300 concurrent
  tasks. This is well within one Airflow deployment with Celery/K8s executors and
  two schedulers.

**Architecture**

```
 Sources -> landing (S3/GCS, partitioned dt/hr, _SUCCESS or event notifications)
   clickstream: Kafka -> Flink/Spark streaming -> lakehouse tables (not Airflow)
 Airflow (managed or Helm, multiple executors):
   - ingestion DAGs per source x region (mapped over regions/countries)
   - dbt models in the warehouse triggered per partition (Cosmos or dbt CLI pods)
   - Assets/Datasets link ingestion -> marts -> reports -> ML features
   - ML: weekly retrain via KubernetesPodOperator (GPU node pool), batch scoring
 Warehouse/lakehouse: Snowflake/BigQuery or Iceberg + Trino/Spark
 Observability: metrics, OpenLineage -> catalog, freshness monitors, PagerDuty
```

**Data model**: bronze raw by `dt/hr/region`; silver cleaned facts
(`fact_orders`, `fact_payments`) partitioned by `order_date`; gold marts by region and
day; a `load_audit` table and quarantine tables per source.

**Scheduling**: region-specific DAGs with timetables in UTC aligned to each region's
business day (custom timetable or cron per region); dataset-driven downstream marts;
hourly funnel DAG on `CronDataIntervalTimetable` with a 3-hour lookback rerun.

**Failure handling**: sensors in reschedule/deferrable mode with timeouts tied to the
SLA; retries with backoff and error taxonomy; WAP gates; idempotent partition
overwrites; pools per warehouse and per API; dead-man freshness alerts on gold
tables; runbooks linked in `doc_md`.

**Trade-offs to discuss**: one Airflow per region (blast radius, compliance) vs one
global deployment (simpler ops); Celery (fast start) vs Kubernetes executor
(isolation); dbt-in-Airflow granularity (one task per model vs per project); managed
service vs self-hosted; streaming for clickstream instead of hourly batch.

---

## 6. Tie it to your experience (STAR prompts, fill in honestly)

1. **Idempotency incident.** "At [company/team], our [pipeline] produced duplicate
   rows after [retries/backfill]. (S) ... (T) I had to [make reruns safe]. (A) I
   changed the load to [delete+insert / MERGE / partition overwrite] and added
   [test/check]. (R) Reruns became safe; we eliminated [N incidents/month]."
2. **Late or missing upstream data.** "Our [source] often arrived [late/incomplete].
   I introduced [sensor / marker file / contract], set [timeout/alert], and
   [result]."
3. **Data-quality gate.** "Bad data from [source] reached [dashboard/model]. I added
   [checks] before publish and a quarantine table; [result, e.g. caught X issues
   before stakeholders saw them]."
4. **Performance/scale.** "A [DAG/job] took [X h]. I found [bottleneck: slots,
   skew, top-level code, one giant task] and changed [mapping/pools/pushdown], cutting
   it to [Y]."
5. **Platform improvement.** "I standardised [default_args / CI DAG tests / shared
   operators / secrets backend] across [N] DAGs, which reduced [failures/onboarding
   time]."
6. **Migration.** "We moved [cron scripts / Airflow 1.x / another tool] to
   [Airflow 2/3 / managed service]. My part was [..]; the hardest issue was [..]."
7. **Incident response.** "At [time], [pipeline] failed because [root cause]. I
   [mitigated], communicated to [stakeholders], and prevented recurrence with [..]."

Tip: prepare one story for each of: a failure you caused and fixed, a trade-off you
argued for, and a time you simplified something.

---

## 7. Red flags to avoid and phrases that signal seniority

**Red flags**
- "`execution_date` is when the DAG runs." (It is a label; and the name is gone.)
- "I pass the DataFrame to the next task through XCom."
- "We set `retries=0` so failures are visible." / "We retry everything 10 times."
- "We use `datetime.now()` to know which day to load."
- "Airflow processes the data." (It orchestrates; engines process.)
- "Backfills are just running the script in a loop."
- Not knowing what happens on rerun, or which component parses DAG files.
- Choosing a tool by syntax only, ignoring operations and migration cost.

**Phrases that signal seniority**
- "Every task is idempotent and keyed by the data interval, so the recovery strategy
  is simply 'clear and rerun'."
- "I separate transient from permanent failures; only transient ones get retries."
- "XCom carries pointers and counts; data stays in storage."
- "Orchestration is thin: logic lives in a tested package, which keeps the
  orchestrator replaceable."
- "Pools encode shared-resource limits explicitly instead of hoping for no
  contention."
- "Write-audit-publish: nothing reaches consumers without passing the gate."
- "Dataset events coalesce, so the consumer handles a range."
- "I would monitor freshness of the output table, not only DAG success."

---

## 8. One-page cheat sheet

**Defaults and numbers (Airflow 2.10)**

| Setting | Default |
|---|---|
| `parallelism` | 32 per scheduler |
| `max_active_tasks_per_dag` | 16 |
| `max_active_runs_per_dag` | 16 |
| `default_pool` slots | 128 |
| `min_file_process_interval` | 30 s |
| `dag_dir_list_interval` | 300 s |
| `dagbag_import_timeout` | 30 s |
| Sensor `poke_interval` / `timeout` | 60 s / 7 days |
| `max_map_length` | 1024 |
| Triggerer capacity | ~1000 triggers |
| `catchup_by_default` | True (False in Airflow 3) |

**This repo's values**: retries 3, backoff 1 min -> max 15 min, task timeout 30 min,
sensor reschedule every 5 min for up to 6 h, `max_active_runs=3`, mapped transforms
max 4, pools `duckdb_warehouse=1`, `mock_api=2`, reject ratio <= 5%, anomaly > 40%
vs 7-day mean.

**Commands**

```bash
airflow dags list
airflow dags list-import-errors
airflow dags test ecom_daily_ingest 2026-01-05
airflow tasks test ecom_daily_ingest stage_partition 2026-01-05
airflow tasks render ecom_daily_ingest extract.wait_for_orders 2026-01-05
airflow dags backfill -s 2026-01-01 -e 2026-01-14 ecom_daily_ingest   # 2.x
airflow backfill create --dag-id X --from-date A --to-date B           # 3.x
airflow tasks clear ecom_daily_ingest -s D -e D --only-failed --yes
airflow pools set duckdb_warehouse 1 "single writer"
airflow db clean --clean-before-timestamp 2026-01-01 --yes
```

**Definitions in one line**
- Data interval: the period of data a run owns, `[start, end)`.
- Idempotent: N runs = 1 run. Deterministic: same input, same output.
- Sensor: waits; reschedule frees the slot; deferrable hands off to the triggerer.
- Mapping: N task instances created at run time from upstream data.
- Dataset: URI in `outlets`; consumers run on update; events coalesce.
- Pool: cross-DAG slot budget for a shared resource.
- WAP: write to staging, audit, publish atomically.
- Trigger rule for joins after branches: `none_failed_min_one_success`.
