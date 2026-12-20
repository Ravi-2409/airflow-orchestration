![03-airflow-orchestration](docs/cover.png)

# Workflow Orchestration with Apache Airflow: E-commerce Daily Pipeline

> **Printable guide:** this README, every learning doc and the interview prep are also bundled as one PDF in [docs/GUIDE.pdf](docs/GUIDE.pdf).

A teaching-quality, production-minded Apache Airflow 2.x project. It orchestrates the
nightly data pipeline of **Nimbus Mart**, a fictional online retailer selling in seven
countries (US, GB, DE, FR, IN, BR, JP). Every night the order system and the payment
provider export one CSV per day, and an exchange-rate API publishes daily FX rates.
Two Airflow DAGs, linked by a Dataset, turn this into a clean `fact_orders` table in
US dollars (partitioned by day, loaded idempotently), a daily KPI report, and revenue
anomaly alerts. The repo exists to *learn* orchestration end to end, from "why not
cron?" to deferrable operators and deployment on Kubernetes, and to be explained
confidently in an interview.

## Architecture

```
  UPSTREAM (generated, deterministic)          MOCK FX API (docker service)
  landing/orders/dt=D/orders.csv + _SUCCESS    GET /v1/fx-rates?date=D
  landing/payments/dt=D/payments.csv + _SUCCESS       |
          |                                           |
 +--------v-------------------- ecom_daily_ingest (@daily, producer) -------------+
 |  extract (TaskGroup)                                                           |
 |    wait_for_orders   FileSensor, mode=reschedule ---+                          |
 |    wait_for_payments FileSensor, mode=reschedule ---+--> stage_partition       |
 |    fetch_fx_rates    custom operator + hook --------+    (XCom: countries)     |
 |                                                            |                   |
 |  transform (TaskGroup)  transform_country.expand(country)  x7, max 4 parallel  |
 |                                                            |                   |
 |  quality_gate (PythonOperator, write-audit-publish) -------+                   |
 |                                                            |                   |
 |  load (TaskGroup)  load_partition: DELETE+INSERT in 1 txn  pool=duckdb(1 slot) |
 |                    outlets=[FACT_ORDERS]  ->  log_summary (BashOperator)       |
 +-------------------------------------|------------------------------------------+
                                       | Dataset event (data-aware scheduling)
 +-------------------------------------v--- ecom_daily_reporting (consumer) ------+
 |  resolve_partitions -> build_report.expand(day) -> route_alerts (@task.branch) |
 |        -> alerting.send_anomaly_alert | alerting.all_clear -> done (join)      |
 +--------------------------------------------------------------------------------+
 ecom_maintenance (@weekly): retention (BashOperator) -> ShortCircuit -> CHECKPOINT

 Storage: data/landing (bronze CSV) -> data/staging (Parquet) -> DuckDB mart.*
 Airflow: webserver | scheduler (LocalExecutor) | triggerer | Postgres metadata DB
```

## Tech stack

| Tool | Why it is used | Alternatives |
|---|---|---|
| Apache Airflow 2.10 | Scheduling, retries, sensors, lineage between DAGs | Dagster, Prefect, Argo |
| LocalExecutor | Simplest real executor for one machine | Celery, Kubernetes |
| Postgres 16 | Airflow metadata DB | MySQL, managed RDS/Cloud SQL |
| DuckDB | Local single-file warehouse | Postgres, Snowflake, BigQuery |
| pandas | Row-level cleaning and joins | Polars, Spark, warehouse SQL |
| Parquet | Columnar staging format | CSV, Avro, Iceberg/Delta |
| Docker Compose | Local infrastructure | Helm on K8s, MWAA, Composer |
| pytest + ruff | Tests and lint | unittest, flake8/black |
| GitHub Actions | CI: lint, unit tests, DAG integrity | GitLab CI, Jenkins |

## How it works (data flow)

1. **Generate upstream data**: `scripts/generate_data.py` writes one day of orders and
   payments into `data/landing/<source>/dt=YYYY-MM-DD/` and then an empty `_SUCCESS`
   marker. Data is deterministic (seeded by the date) and deliberately dirty:
   duplicates, nulls, negative amounts, unknown currencies, rows from the wrong day,
   and a simulated UK checkout outage on the 13th of every month.
2. **Wait** (`extract.wait_for_*`): FileSensors in reschedule mode wait for the
   markers for the run's `data_interval_start` without holding worker slots.
3. **Fetch FX** (`extract.fetch_fx_rates`): a custom operator uses a custom hook
   (Connection `ecom_mock_api`) to call the mock API and lands the raw JSON. Transient
   errors are retried with exponential backoff; permanent ones fail fast.
4. **Stage** (`stage_partition`): validates the column contract, clears old staging
   output for the day, writes Parquet, and returns small metadata (countries).
5. **Transform** (`transform.transform_country`): dynamic task mapping, one task per
   country. Cleans and de-duplicates orders, quarantines bad rows with a reason,
   aggregates payments, converts to USD, writes `country=XX.parquet`.
6. **Audit** (`quality_gate`): uniqueness, not-null, non-negative, partition match,
   reject ratio <= 5% (errors), plus warnings. Errors raise `AirflowFailException`.
7. **Publish** (`load.load_partition`): one transaction deletes and re-inserts the
   day in `mart.fact_orders` and `mart.agg_daily_country`, writes `mart.load_audit`,
   and emits the `FACT_ORDERS` Dataset event.
8. **Report** (`ecom_daily_reporting`): triggered by the Dataset; reports every day in
   its (possibly coalesced) data interval, detects revenue anomalies vs the trailing
   7-day mean, and branches to an alert (webhook or log) or an all-clear.

## Quickstart

### Option A: without Docker (no Airflow needed, ~1 minute)

```bash
make setup                          # .venv with pandas, duckdb, pytest, ruff
. .venv/bin/activate
make run                            # generate 2026-01-01..14 and run the pipeline
make report DAY=2026-01-13          # print the KPIs of the outage day
make test                           # unit + integration + static DAG tests
```

Expected output of `make run` (abridged):

```
2026-01-01: loaded=1306 revenue_usd=69,092.37 anomalies=0
2026-01-02: loaded=1673 revenue_usd=85,608.45 anomalies=0
...
2026-01-12: loaded=1664 revenue_usd=87,638.06 anomalies=0
2026-01-13: loaded=1310 revenue_usd=66,763.50 anomalies=1
2026-01-14: loaded=1550 revenue_usd=77,724.61 anomalies=0
```

The report `data/reports/daily_sales/dt=2026-01-13/report.md` lists the anomaly:
`GB: 2,839.24 vs baseline 11,117.38 (-74.5%)`.

### Option B: full Airflow stack with Docker Compose

Requirements: Docker with Compose v2, about 4 GB of RAM for Docker.

```bash
make up                 # creates .env (your uid), generates data, builds and starts
# open http://localhost:8080  (user: airflow, password: from .env, default changeme)
make backfill START=2026-01-01 END=2026-01-14   # load the history (unpauses reporting)
make logs               # follow the scheduler
make down               # stop (docker compose down -v also drops the metadata DB)
```

What you should see in the UI: 14 successful `ecom_daily_ingest` runs (backfill),
one or more `ecom_daily_reporting` runs triggered by the Dataset, the branch
`alerting.send_anomaly_alert` taken for the run covering 2026-01-13, and the Datasets
view linking both DAGs. Try `MOCK_API_FAILURE_RATE=0.5 make up` to watch retries with
backoff, or delete a `_SUCCESS` file to watch the sensor reschedule.

Useful commands (inside the stack):

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags test ecom_daily_ingest 2026-01-05
docker compose exec airflow-scheduler airflow tasks clear ecom_daily_ingest \
  -s 2026-01-05 -e 2026-01-05 --yes
make test-dags          # DAG integrity tests inside the Airflow container
```

## Repository structure

```
.
|-- README.md                 this file
|-- docker-compose.yml        Airflow (LocalExecutor) + Postgres + triggerer + mock API
|-- Dockerfile                apache/airflow:2.10.5 + our deps, installed with constraints
|-- Makefile                  setup, data, run, test, lint, up/down, backfill, clean
|-- requirements*.txt         runtime / dev / Airflow (with constraints instructions)
|-- pyproject.toml            package metadata, pytest and ruff configuration
|-- .env.example              placeholders for uid, passwords, connections, webhook
|-- .github/workflows/ci.yml  lint + unit tests; DAG integrity with real Airflow
|-- dags/
|   |-- ecom_daily_ingest.py      producer: sensors, operator, mapping, gate, Dataset
|   |-- ecom_daily_reporting.py   consumer: Dataset schedule, mapping, branching, join
|   `-- ecom_maintenance.py       weekly: BashOperator CLI, ShortCircuit, pool
|-- plugins/ecom_airflow/
|   |-- hooks/mock_api_hook.py           custom hook: Connection -> API client
|   |-- operators/fx_rates_operator.py   custom operator with templated fields
|   |-- datasets.py                      Dataset URIs shared by producer and consumer
|   `-- defaults.py                      default_args, pools, Variable access helper
|-- src/ecom_pipeline/            business logic, NO Airflow imports
|   |-- mock_data.py    deterministic dirty data generator
|   |-- mock_api.py     stdlib HTTP server for FX rates (optional failure rate)
|   |-- api_client.py   HTTP client with transient/permanent error taxonomy
|   |-- partitions.py   data interval -> partition keys and paths
|   |-- extract.py      landing -> staging, column contract, FX landing
|   |-- transform.py    cleaning, dedup, quarantine, payments, FX, fact build
|   |-- quality.py      data-quality checks and report
|   |-- warehouse.py    DuckDB schema, idempotent partition load
|   |-- reporting.py    KPIs, anomaly detection, report files
|   |-- alerting.py     callbacks and webhook alerts
|   |-- pipeline.py     whole pipeline without an orchestrator (+ retention)
|   `-- cli.py          command line used by Makefile and BashOperator
|-- scripts/            generate_data.py, run_local.py
|-- tests/              unit, integration, static DAG checks; tests/dags needs Airflow
`-- docs/               learning docs 01-09 + INTERVIEW_PREP.md
```

## What you'll learn

- Why orchestration exists, and how it differs from cron and from streaming.
- Airflow's architecture: scheduler, DAG processor, webserver, executors, workers,
  triggerer, metadata DB; the DAG run and task instance lifecycle.
- Logical dates and data intervals; idempotency and determinism; catchup, backfill
  and clearing.
- TaskFlow vs classic operators, templating, XCom done right, TaskGroups, branching
  and trigger rules, Variables/Connections via env vars, custom hooks and operators.
- Sensors (poke/reschedule/deferrable), dynamic task mapping, Datasets.
- Retries with exponential backoff, timeouts, SLAs and callbacks, pools and
  concurrency limits, data-quality gates.
- Testing and CI for DAGs, deployment on MWAA, Cloud Composer, Astronomer and Helm.
- How Airflow compares with Dagster, Prefect and Argo Workflows.

Read in this order:

1. [docs/01-orchestration-fundamentals.md](docs/01-orchestration-fundamentals.md)
2. [docs/02-airflow-architecture.md](docs/02-airflow-architecture.md)
3. [docs/03-scheduling-logical-dates-backfills.md](docs/03-scheduling-logical-dates-backfills.md)
4. [docs/04-writing-dags-taskflow-operators.md](docs/04-writing-dags-taskflow-operators.md)
5. [docs/05-sensors-deferrable-mapping-datasets.md](docs/05-sensors-deferrable-mapping-datasets.md)
6. [docs/06-reliability-retries-pools-quality.md](docs/06-reliability-retries-pools-quality.md)
7. [docs/07-testing-ci-deployment.md](docs/07-testing-ci-deployment.md)
8. [docs/08-airflow-vs-alternatives.md](docs/08-airflow-vs-alternatives.md)
9. [docs/09-glossary.md](docs/09-glossary.md)
10. [docs/INTERVIEW_PREP.md](docs/INTERVIEW_PREP.md)

## Production considerations

**Scale.** Replace local files with object storage (S3/GCS/ADLS) and DuckDB with a
warehouse or lakehouse. Push heavy transforms into the warehouse (SQL/dbt) or Spark
and keep Airflow tasks as submit-and-wait (deferrable). Switch to Celery with KEDA or
the KubernetesExecutor, run two schedulers and two triggerers, and batch dynamic
mapping when keys grow into the thousands.

**Cost.** Scale workers to zero when idle (KEDA/Kubernetes), stagger schedules to
flatten peaks, use pools to cap warehouse concurrency, and clean the metadata DB
(`airflow db clean`). Managed services have a fixed environment cost; compare it to
the engineering time of self-hosting.

**Security.** No secrets in code: Connections from a secrets backend (Vault, AWS
Secrets Manager, GCP Secret Manager), a real Fernet key, RBAC in the UI, least-privilege
IAM per environment, private networking for the metadata DB, and images built from
pinned constraints and scanned in CI. Airflow 3 additionally removes direct DB access
from tasks.

**Monitoring.** Failure callbacks to chat/paging, StatsD/OpenTelemetry metrics
(scheduler heartbeat, queued tasks, durations, pool usage), remote logging,
OpenLineage for lineage, and freshness checks on `mart.fact_orders` (alert if the
newest `order_date` is older than ~30 hours). `mart.load_audit` records every load.

## Next steps and extensions

- Swap DuckDB for Postgres (add a service + `PostgresHook`) or Snowflake/BigQuery.
- Make `FileSensor` deferrable, or replace it with an S3 event -> Dataset event.
- Add dbt models for the gold layer and orchestrate them with Astronomer Cosmos.
- Attach the partition to Dataset events (`outlet_events` extras, 2.10+).
- Port to Airflow 3 (`airflow.sdk`, Assets, Deadline Alerts) and compare.
- Deploy with the official Helm chart on kind/minikube with KubernetesExecutor.
- Add OpenLineage and a Great Expectations or Soda check suite.

## How to talk about this in an interview

Lead with the problem, then the three ideas that make it robust: **partition by data
interval, idempotent writes, fail-fast quality gate**. Then show the Airflow features
as answers to concrete risks: sensors in reschedule mode (late files without slot
starvation), mapping (unknown fan-out), pools (single-writer warehouse), Datasets
(loose coupling between teams), backoff vs `AirflowFailException` (transient vs
permanent errors). Finish with what you would change at 100x. Full scripts,
30 model answers, a system design question and a cheat sheet are in
[docs/INTERVIEW_PREP.md](docs/INTERVIEW_PREP.md).

## License

MIT, see [LICENSE](LICENSE).
