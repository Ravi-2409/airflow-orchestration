# 08 - Airflow vs Dagster, Prefect, Argo Workflows (and Friends)

> Reading time: ~20 minutes. Goal: compare orchestrators with nuance, the way a
> senior engineer would in a design review, and know when Airflow is *not* the answer.

## 1. The mental models

Each tool has a different answer to "what is the primary thing you define?"

| Tool | You primarily define | Execution model |
|---|---|---|
| Airflow | Tasks in a DAG, run on a schedule per interval | Scheduler + executor + workers |
| Dagster | Software-defined **assets** (data products) | Asset graph materialised by runs |
| Prefect | Python **flows** calling tasks, dynamic at run time | API + workers polling work pools |
| Argo Workflows | **Containers** as steps in a K8s custom resource | Kubernetes controller, pod per step |

### Airflow: task-centric, schedule-centric

You describe *work* ("load orders for this interval"). Data is implicit; Datasets
(Assets in Airflow 3) add data-awareness on top. Strengths: maturity (since 2014,
Apache top-level project), huge provider ecosystem (hundreds of integrations),
managed offerings on every cloud, large talent pool, strong interval/backfill
semantics. Weaknesses: historically awkward local development and testing, the
scheduler/parse model has overhead for very dynamic or very high-frequency work,
and passing data between tasks is deliberately limited.

### Dagster: asset-centric

You describe *data products* and how to compute them:

```python
@asset(partitions_def=DailyPartitionsDefinition(start_date="2026-01-01"))
def fact_orders(context, raw_orders, fx_rates):
    ...
```

The graph is derived from asset dependencies. Partitions, freshness policies,
lineage, data-quality checks (asset checks) and IO managers (how assets are stored
and loaded) are first-class. Local dev and unit testing are excellent; types and
resources make code testable. Trade-offs: smaller ecosystem than Airflow, a
different way of thinking that teams must adopt, and the full experience is best
with Dagster+ (commercial) or significant self-hosting effort.

### Prefect: Python-first, dynamic

```python
@flow(retries=2)
def daily(ds: str):
    countries = list_countries(ds)
    for c in countries:          # plain Python control flow, decided at run time
        transform.submit(c, ds)
```

No DAG has to be declared up front; flows are just Python with decorators,
so loops, conditionals and dynamic fan-out are natural. Deployments, work pools
and workers separate orchestration (Prefect server/Cloud) from execution (your
infrastructure). Trade-offs: interval/backfill semantics are less central than in
Airflow; ecosystem smaller; major-version transitions have required code changes.

### Argo Workflows: Kubernetes-native

A workflow is a Kubernetes custom resource (YAML): each step is a container, the
controller schedules pods, artifacts move through S3/MinIO. Excellent for
container-heavy, compute-heavy work (ML training, batch inference, CI-like
pipelines), massive parallelism, and teams that already live in Kubernetes. Often
paired with **Argo Events** (event triggers) and the basis for **Kubeflow
Pipelines**. Trade-offs: YAML (or Hera/Couler Python SDKs) instead of Python-first
authoring, requires Kubernetes, fewer batteries for data concepts (intervals,
backfills, sensors on data systems).

## 2. Side-by-side

| Concern | Airflow | Dagster |
| --- | --- | --- |
| Authoring | Python DAGs | Python assets/ops |
| Dynamic fan-out | Task mapping | Dynamic outputs/partitions |
| Intervals/backfills | Core concept | Partitions (core) |
| Data awareness | Datasets/Assets | Core concept |
| Local testing | Good with discipline | Excellent |
| Ecosystem | Largest | Growing |
| Managed options | MWAA, Composer, Astro | Dagster+ |
| Isolation per step | Executor-dependent | Executor-dependent |

| Concern | Prefect | Argo |
| --- | --- | --- |
| Authoring | Python flows | YAML / SDKs |
| Dynamic fan-out | Native Python | `withItems`/`withParam` |
| Intervals/backfills | Possible, less central | Manual |
| Data awareness | Events/automations | Artifacts only |
| Local testing | Excellent | Needs K8s (kind/minikube) |
| Ecosystem | Growing | K8s ecosystem |
| Managed options | Prefect Cloud | Akuity, self-host |
| Isolation per step | Work pool dependent | Always (pod/step) |

## 3. Other tools you will hear about

- **Luigi** (Spotify): early Python orchestrator, target-based; largely legacy now.
- **Mage, Kestra**: newer orchestrators (Kestra is YAML/declarative, event-driven).
- **dbt Cloud jobs / dbt Core + orchestrator**: dbt orchestrates *SQL models* inside a
  warehouse; usually triggered by Airflow/Dagster (Cosmos renders dbt models as
  Airflow tasks).
- **AWS Step Functions**, **Azure Data Factory**, **Google Workflows**:
  cloud-native, serverless state machines; great for simple cloud-only flows,
  vendor lock-in and limited Python.
- **Temporal / Cadence**: *durable execution* for application workflows
  (long-running business processes with strong guarantees), not data intervals.
- **Kubeflow Pipelines / Metaflow / Flyte**: ML-oriented orchestrators with
  experiment tracking, typed artifacts and container isolation (Flyte is K8s-native
  and strongly typed).

## 4. How to choose (a decision guide)

```
 Do most steps run as containers on Kubernetes (ML, heavy compute)?
   yes -> Argo / Flyte / Kubeflow   (or Airflow + KubernetesPodOperator)
   no  |
       v
 Is the main abstraction "data products with lineage and freshness"?
   yes -> Dagster (or Airflow 3 assets if you are already on Airflow)
   no  |
       v
 Is the workload very dynamic, event-driven, Python-heavy, small team?
   yes -> Prefect
   no  |
       v
 Many integrations, interval/backfill semantics, managed cloud offerings,
 hiring pool, existing Airflow estate?
   yes -> Airflow
```

Non-technical factors frequently decide: what the platform team already runs,
managed offerings on your cloud, hiring, compliance, and migration cost. A
pragmatic senior answer often is: "we standardised on Airflow because of the
ecosystem and our managed environment; we run container-heavy ML steps with
`KubernetesPodOperator`, and we keep business logic in packages, so the
orchestrator remains replaceable."

## 5. How this repo would look in other tools

The *business logic* (`src/ecom_pipeline`) would not change at all. Only the
orchestration layer would:

| Concept here | Dagster | Prefect | Argo |
|---|---|---|---|
| `ecom_daily_ingest` DAG | Asset job over daily partitions | `@flow` deployed on a schedule | `CronWorkflow` |
| FileSensor | `@sensor` creating run requests | Event trigger / polling task | Argo Events (S3/file) |
| Mapping over countries | Dynamic outputs / static partitions | `transform.map(countries)` | `withParam` fan-out |
| FACT_ORDERS Dataset | Asset dependency `fact_orders` | Automation on event | Workflow-of-workflows |
| Quality gate | Asset checks (blocking) | Task raising on failure | Step with exit code |
| Pool `duckdb_warehouse` | Concurrency pools / tags | Global concurrency limits | Semaphore / mutex |
| default_args retries | `RetryPolicy` | `retries`, `retry_delay_seconds` | `retryStrategy` |

That table is itself a strong interview answer to "how portable is your design?"

## 6. Airflow 3: closing gaps

Airflow 3 addresses several historic criticisms: asset-centric authoring with
`@asset`, DAG versioning, a modern React UI, the Task SDK and Task Execution API
(tasks no longer need DB credentials, enabling remote/edge execution with the Edge
Executor), event-driven scheduling (asset watchers on message queues), backfills run
by the scheduler, and better support for non-interval runs (logical date can be
`None`). When comparing tools today, compare against Airflow 3, not Airflow 1.10.

## 7. Pitfalls in tool debates

- Comparing a tool's best feature with another's worst (e.g. Dagster assets vs
  Airflow 1.x SubDAGs).
- Ignoring migration cost: hundreds of DAGs, operators, alerts, runbooks.
- Choosing by authoring syntax alone; operations (upgrades, scaling, on-call) cost
  far more over the lifetime.
- Forgetting that orchestration should be thin: if logic is in packages, switching
  is mostly rewriting wrappers.

## 8. Check yourself

1. Describe the core abstraction of Airflow, Dagster, Prefect and Argo in one line
   each.
2. When would you pick Argo Workflows over Airflow?
3. What is the Dagster equivalent of a partitioned Airflow DAG plus a Dataset?
4. Name two Airflow 3 features that respond to criticisms from Dagster/Prefect users.
5. How does this repo keep the orchestrator replaceable?

### Answers

1. Airflow: scheduled DAGs of tasks per data interval. Dagster: software-defined
   assets. Prefect: dynamic Python flows. Argo: containers as steps of a Kubernetes
   custom resource.
2. Container-native, compute-heavy or massively parallel workloads (ML training,
   batch inference) by teams already standardised on Kubernetes, where per-step
   isolation and K8s-native operations matter more than data-system integrations.
3. A daily-partitioned asset (`fact_orders`) with upstream asset dependencies; the
   consumer is a downstream asset or an asset sensor/automation.
4. Asset-centric authoring (`@asset`), DAG versioning, Task SDK/Execution API,
   better local/dev experience, scheduler-managed backfills.
5. Business logic in `src/ecom_pipeline` with no Airflow imports, tested
   independently; DAG files only wire scheduling, dependencies and resources.
