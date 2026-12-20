# 07 - Testing, CI/CD, Deployment Patterns and Anti-patterns

> Reading time: ~30 minutes. Code references: `tests/`, `.github/workflows/ci.yml`,
> `Dockerfile`, `docker-compose.yml`, `requirements-airflow.txt`, `Makefile`.

## 1. Why DAG code needs its own testing strategy

A broken DAG file fails *silently* from a user's point of view: the scheduler
records an import error and the DAG disappears from the UI, so tomorrow's run simply
never happens. And a logically wrong DAG (a branch that returns a misspelled task id,
a missing pool) fails only at run time, often at 02:00. Testing must catch both
classes before deploy, cheaply.

## 2. The testing pyramid for Airflow

```
                    /\        end-to-end: real Airflow, real services
                   /  \       (staging env, `airflow dags test`, few, slow)
                  /----\
                 / DAG  \     DAG integrity: DagBag loads, no cycles,
                / integ. \    conventions, wiring (seconds, needs Airflow)
               /----------\
              / operators  \  custom hooks/operators against fakes or
             /  & hooks     \ local servers (seconds)
            /----------------\
           /   business logic \  pure Python: transforms, quality rules,
          /   (unit + small    \ idempotency of loads (milliseconds,
         /     integration)     \ NO Airflow needed) <- most tests live here
        /------------------------\
```

The architectural decision that makes this possible: **business logic lives in
`src/ecom_pipeline` and never imports Airflow**. Look at the test suite:

| File | Layer | Needs Airflow |
|---|---|---|
| `tests/test_transform.py` | Unit: cleaning, dedup, FX, payment status | No |
| `tests/test_quality.py` | Unit: every DQ rule | No |
| `tests/test_warehouse.py` | Integration: idempotent load, rollback | No |
| `tests/test_pipeline.py` | End-to-end without orchestrator | No |
| `tests/test_api_client.py` | Client vs a real local HTTP server | No |
| `tests/test_alerting.py` | Callbacks with fake contexts | No |
| `tests/test_dag_static.py` | AST checks of DAG files | No |
| `tests/dags/test_dag_integrity.py` | DagBag, cycles, wiring | Yes (skipped locally) |
| `tests/dags/test_custom_operator.py` | Hook/operator with env Connection | Yes |

`tests/dags/conftest.py` starts with
`pytest.importorskip("airflow", ...)`: on a laptop without Airflow those tests are
*skipped*; in CI and inside the container they run.

## 3. DAG integrity tests in detail

```python
@pytest.fixture(scope="session")
def dagbag():
    from airflow.models import DagBag
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)

def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}
```

What `tests/dags/test_dag_integrity.py` verifies:

- **No import errors** (syntax errors, missing packages, bad arguments, unknown
  operator kwargs, duplicate task ids).
- **No cycles** (`check_cycle`).
- **Conventions**: owner, retries >= 1, `execution_timeout`, failure callback,
  tags, `doc_md`, explicit `catchup=False`.
- **Wiring**: sensors are in reschedule mode; `quality_gate` sits between transform
  and load; the loader uses the 1-slot pool; transform is a `MappedOperator`.
- **Datasets**: the producer's outlet URI is in the consumer's schedule.
- **Branching**: the branch's direct downstreams are exactly the ids it may return,
  and the join uses `none_failed_min_one_success`.
- **Parse time**: no file takes over 2 seconds to import (`dagbag_stats`).

And `tests/test_dag_static.py` adds AST-based rules that do not need Airflow at all:
no `Variable.get` / `BaseHook.get_connection` at module level, no pandas/DuckDB
imports at the top, static `start_date`, required DAG kwargs present.

## 4. Other useful test techniques

- **`dag.test()`** (2.5+) runs a full DAG run in one Python process, no scheduler,
  great for debugging in an IDE: `ecom_daily_ingest().test(logical_date=...)`.
  It needs a metadata DB (SQLite is fine) and real inputs.
- **`airflow tasks test <dag> <task> <date>`** runs one task without recording state
  or checking dependencies.
- **`airflow dags test <dag> <date>`** the CLI version of `dag.test()`.
- **Render checks**: `airflow tasks render ...` shows templated fields.
- **Golden-file tests** for transforms: small input CSV -> expected output CSV.
- **Contract tests** for upstream files: `extract.check_columns` raises
  `SchemaError`, covered in `test_stage_enforces_the_column_contract`.
- **Idempotency tests**: run a load twice, assert the same state
  (`test_ingest_is_idempotent_end_to_end`).

## 5. CI pipeline (`.github/workflows/ci.yml`)

```
 push / PR
   |
   +--> job lint-and-unit-tests  (Python 3.11, no Airflow, ~1 min)
   |      pip install -r requirements-dev.txt
   |      ruff check . && ruff format --check .
   |      pytest -q                  (Airflow tests auto-skip)
   |
   +--> job dag-integrity (needs: previous job)
          pip install apache-airflow==2.10.5 + our deps
               --constraint constraints-2.10.5/constraints-3.11.txt
          airflow db migrate         (throwaway SQLite)
          pytest -q tests/dags
          airflow dags list / list-import-errors
```

### Why the constraints file is non-negotiable

Airflow has hundreds of transitive dependencies. A plain `pip install
apache-airflow` resolves *today's* latest versions of all of them, which may break
Airflow tomorrow. The official constraints file pins the exact set the Airflow team
tested for that Airflow and Python version. Always install Airflow, providers and
your own requirements with `--constraint`, in CI **and** in the image (`Dockerfile`).
When you upgrade Airflow, you upgrade the constraints URL with it.

### CD (deployment) options

| Strategy | How | Notes |
|---|---|---|
| Bake DAGs into the image | `COPY dags/` in Dockerfile, roll out | Immutable, versioned; redeploy per change |
| git-sync sidecar | Pods pull the repo every N seconds | Fast iteration; image only for deps |
| Object storage sync | CI copies `dags/` to S3/GCS | How MWAA and Composer work |
| Astro deploy | `astro deploy` (image or DAG-only) | Astronomer's managed flow |

Whatever the mechanism: run the integrity tests **before** the sync, deploy to a
staging environment first for risky changes, and remember that DAG files reach
schedulers and workers at slightly different times (keep changes backward
compatible for in-flight runs, or pause the DAG during the deploy).

## 6. Deployment patterns

### 6.1 Local (this repo)

Docker Compose with LocalExecutor, Postgres and a triggerer. Fine for learning and
for small teams on a single VM, but a single point of failure.

### 6.2 Amazon MWAA (Managed Workflows for Apache Airflow)

- You provide an S3 bucket with `dags/`, `plugins.zip`, `requirements.txt` and an
  optional startup script; AWS runs schedulers, web server, Celery workers (SQS
  broker) and the metadata DB in its account.
- Environment classes size the scheduler/web server; workers autoscale between
  min and max.
- IAM execution role for AWS access; Secrets Manager as secrets backend.
- Trade-offs: little ops work and AWS-native integration; but slower to adopt new
  Airflow versions, limited control over the image, and a cost floor even when idle.

### 6.3 Google Cloud Composer

- Managed Airflow on Google infrastructure (Composer 2 runs on GKE Autopilot;
  Composer 3 hides the cluster). DAGs live in a GCS bucket synced to components.
- Workers autoscale; integrates with Secret Manager, Cloud Logging/Monitoring and IAM.
- Trade-offs similar to MWAA: easy and integrated, fewer knobs, environment cost.

### 6.4 Astronomer (Astro)

- Commercial Airflow platform from a major Airflow contributor; runs in its cloud or
  yours. Astro CLI (`astro dev start`) gives a local environment close to production.
- Astro Runtime images, deployment API, CI/CD integrations, DAG-only deploys,
  worker queues with different machine sizes, observability features.
- Good when you want managed Airflow across clouds with fast version adoption.

### 6.5 Self-hosted on Kubernetes with the official Helm chart

```
 helm repo add apache-airflow https://airflow.apache.org
 helm upgrade --install airflow apache-airflow/airflow -n airflow -f values.yaml
```

Typical `values.yaml` decisions:

| Decision | Common choice |
|---|---|
| Executor | KubernetesExecutor or Celery + KEDA autoscaling |
| Metadata DB | External managed Postgres (RDS/Cloud SQL) + PgBouncer |
| DAG delivery | git-sync sidecar or baked image |
| Logs | Remote logging to S3/GCS/ADLS (pods are ephemeral) |
| Secrets | External secrets backend; Fernet/webserver keys from K8s secrets |
| Images | Your image `FROM apache/airflow:<ver>` with constraints |
| Scaling | 2+ schedulers, 2+ triggerers, HPA on webserver |

Trade-offs: maximum control and lowest marginal cost at scale; but you own upgrades,
DB migrations, security patches, and 24/7 operations. Usually chosen by platform
teams already running Kubernetes, often provisioned with **Terraform** (cluster, DB,
buckets, IAM) plus Helm for the release.

### 6.6 How to choose

| If you... | Choose |
|---|---|
| Are all-in on AWS, small platform team | MWAA |
| Are all-in on GCP | Cloud Composer |
| Want multi-cloud managed, fast upgrades | Astronomer |
| Have a strong K8s platform team, many DAGs | Helm on K8s |
| Are learning or prototyping | Docker Compose / `airflow standalone` |

## 7. Anti-patterns (and the fix)

| Anti-pattern | Why it hurts | Fix |
|---|---|---|
| Top-level code (DB/API calls, heavy imports) | Runs every parse; slow scheduler, DB load | Move into tasks; cheap env reads only |
| Large XComs (DataFrames) | DB bloat, slow UI, size limits | Write to storage, pass paths |
| `datetime.now()` in tasks | Non-deterministic; backfills wrong | Use data interval |
| Non-idempotent writes | Retries duplicate data | Delete+insert, overwrite, MERGE |
| One giant task | No partial retry, no visibility | Split at natural boundaries |
| Thousands of tiny tasks | Scheduler overhead dominates | Batch work; push loops into engines |
| Heavy compute on workers | OOM, noisy neighbours | Spark/warehouse/K8s pods |
| Dynamic DAGs from DB at parse time | Slow, flaky parsing | Generate from files in the repo, or use mapping |
| Poke-mode sensors with long waits | Slot starvation | Reschedule/deferrable |
| Secrets in DAG code or Variables in plain text | Leaks | Connections + secrets backend |
| `start_date=datetime.now()` | Runs never scheduled | Static, tz-aware date |
| No tests, deploy to prod directly | Silent import errors | DAG integrity tests in CI |
| `depends_on_past=True` everywhere | One failure blocks all future runs | Only where truly needed |
| Business logic only inside DAG files | Untestable, unportable | Package + thin DAGs |

### Top-level code, illustrated

```python
# BAD: runs on every parse, in the scheduler's DAG processor
countries = Variable.get("countries", deserialize_json=True)   # DB hit every 30 s
df = pd.read_sql("select ...", engine)                         # heavy + network
for c in countries:
    PythonOperator(task_id=f"t_{c}", ...)                      # DAG shape varies

# GOOD: decide at run time
@task
def list_countries(): ...                                      # runs on a worker
transform.expand(country=list_countries())
```

## 8. Observability in production

- **Metrics**: Airflow emits StatsD or OpenTelemetry metrics (scheduler loop time,
  task durations, pool usage, DAG parse times). Dashboards: queued vs running tasks,
  failed runs per DAG, p95 duration per task, triggerer capacity.
- **Logs**: remote logging so logs survive pod/VM loss.
- **Lineage**: OpenLineage provider sends job/dataset lineage to Marquez/DataHub.
- **Data freshness**: monitor output tables, not only DAG state.
- **Audit**: `mart.load_audit` in this repo records every load with its run id.

## 9. Upgrades

- Read the release notes, especially "significant changes".
- Upgrade in staging with a copy of production metadata (`airflow db migrate`).
- Upgrade constraints, providers and your image together.
- For 2 -> 3: run the `ruff` AIR rules (`AIR301`/`AIR302`...) and the upgrade
  check tooling to find removed APIs (`execution_date`, SubDAGs, SLAs,
  `schedule_interval`, direct DB access in tasks).

## 10. Check yourself

1. Why do most tests in this repo not need Airflow?
2. Name four things a DagBag-based integrity test catches.
3. Why must Airflow be installed with a constraints file?
4. Compare MWAA and self-hosted Helm in two sentences.
5. What is wrong with generating tasks from a database query at module level?
6. How do you debug one DAG run in an IDE without a scheduler?

### Answers

1. All business logic is a plain Python package without Airflow imports; DAG files
   are thin wrappers.
2. Import errors, cycles, missing default_args/tags/owners, wrong wiring (pools,
   datasets, branch targets, mapping), slow parsing.
3. To get a dependency set the Airflow team tested; unpinned transitive dependencies
   can break Airflow at any time.
4. MWAA: AWS runs everything from an S3 bucket, little ops, less control and slower
   upgrades. Helm: full control and cost efficiency at scale, but you operate
   upgrades, DB, security and scaling yourself.
5. It runs on every parse (DB load, slow/flaky parsing, possible import timeouts) and
   the DAG's shape changes between parses; use dynamic task mapping instead.
6. `dag.test()` (or `airflow dags test`) with a local metadata DB.
