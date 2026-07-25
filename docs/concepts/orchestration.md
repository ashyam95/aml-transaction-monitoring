# Orchestration — Airflow, and why pipelines need a conductor

## The problem

A pipeline script answers "what happens"; production needs answers to "who
runs it tomorrow at 2am, who notices when step 3 fails, who re-runs last
Tuesday after the bug fix, and who can show an auditor every run in March."
Cron can start a script on a schedule but knows nothing about dependencies,
retries, history, or re-running the past — every team that starts with cron
ends up reinventing an orchestrator badly.

An orchestrator is that machinery built properly: **scheduler + dependency
graph + retry policy + audit UI**. It processes no data — Spark still does
all the work. Conductor, not orchestra: the same separation-of-concerns
instinct as [storage vs compute vs query](storage-compute-query.md), one
level up.

## In this repo

`dags/aml_daily_pipeline.py` (Airflow 3.3, TaskFlow style —
`from airflow.sdk import dag, task`):

```
ingest_bronze → build_silver → { detect, reconcile_lake }
```

Each task is a thin wrapper around the exact functions the CLI calls; the
CLI remains the dev doorway, Airflow the operational one. The concepts that
click together here:

- **Logical date = batch_id.** Every DAG run carries the date it is *about*
  (Airflow's "logical date"), distinct from when it happens to execute. Our
  batch-keyed design maps onto this one-to-one: the run for Jan 5 processes
  `batch_2026-01-05.csv`, whenever it actually runs.
- **Backfill = our replay, formalized.** `catchup=True` over the simulated
  January makes Airflow schedule all 30 dated runs itself
  (`max_active_runs=1` keeps them in order). What the CLI does with a for
  loop, the orchestrator does with per-day visibility, retries, and history.
- **Retries are safe because writes are idempotent.** When a task dies
  mid-write and retries, partition replace means no duplicates. The
  [idempotency](idempotency.md) discipline was pre-payment for exactly this.
- **Fail-loud gates get an operational surface.** A `SchemaViolation` is now
  a red task in a UI with logs attached, and downstream tasks are
  automatically held. A missing batch file skips the day's run
  (`AirflowSkipException`) rather than failing it — absence of an extract
  and a broken extract are different events.

## Airflow 3 specifics worth knowing

- DAGs use the **Task SDK** (`airflow.sdk`) and TaskFlow decorators; task
  dependencies come from data flow (`build_silver(ingest_bronze())`).
- The **dag-processor** is a separate component (DAG parsing is isolated
  from scheduling), and the webserver is now the **api-server**, which also
  serves the task-execution API.
- The official reference docker-compose runs CeleryExecutor with Redis and
  workers — a multi-node learning setup. Single-node best practice is
  **LocalExecutor**: scheduler executes tasks itself; three fewer services
  (see `docker-compose.yaml`).

## Pitfalls

- Business logic inside DAG files. The DAG should be thin wiring; logic
  lives in the tested package. (Our tasks import pipeline functions inside
  the task body — also keeps DAG *parsing* fast, since the dag-processor
  re-parses files continuously.)
- Confusing execution time with logical date. A backfill run for Jan 5
  executes in July; anything keyed on "now" instead of the logical date
  processes the wrong data.
- Non-idempotent tasks + retries. An orchestrator that retries a blind
  append duplicates data — orchestration *assumes* the idempotency
  discipline, it doesn't create it.
