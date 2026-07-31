"""Daily AML pipeline DAG (Airflow 3.x, TaskFlow / Task SDK style).

One DAG run per simulated banking day: the run's logical date IS the
batch_id, so Airflow's own backfill machinery replays the month exactly the
way `python -m pipeline` loops it — but with per-day visibility, retries,
and run history. `catchup=True` over the simulated January plus
`max_active_runs=1` processes batches strictly in date order.

Every task is a thin wrapper around the same pipeline functions the CLI
uses; retries are safe because every write is idempotent (partition
replace / full overwrite). Each task opens one short-lived Spark session:
against the standalone cluster when SPARK_MASTER is set (the default inside
the Compose stack), otherwise local[2] in the task process itself.

Airflow's run_id is passed through as the pipeline's run_id, so every event
and every Delta commit a run makes traces back to the DAG run in the UI.

Paths resolve from AML_PROJECT_DIR (set by docker-compose to the mounted
repo; defaults to the working directory for local `dags test` runs).
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

PROJECT = Path(os.environ.get("AML_PROJECT_DIR", "."))
RAW = PROJECT / "data" / "raw"
LAKE = PROJECT / "data" / "lake"
CONTRACT = str(PROJECT / "config" / "schemas" / "bronze_transactions.json")
REGISTRY = str(PROJECT / "config" / "pii_registry.yaml")
DETECTION = str(PROJECT / "config" / "detection.yaml")

BRONZE = str(LAKE / "bronze" / "transactions")
SILVER = str(LAKE / "silver" / "transactions")
QUARANTINE = str(LAKE / "silver" / "quarantine")
ACCOUNTS = str(LAKE / "silver" / "accounts")
SAR = str(LAKE / "gold" / "sar_candidates")
RECONCILIATION = str(LAKE / "gold" / "reconciliation")

# Every lake table this DAG produces. Load-bearing: dbt's sources have to be a
# subset of it, and a test enforces that. A source nobody writes is invisible
# until the mart build runs — and on a stale lake it does not even fail, it
# quietly serves whatever was there before. That is precisely how the marts and
# the pipeline had already drifted apart before `build_marts` existed.
WRITTEN_TABLES = frozenset({BRONZE, SILVER, QUARANTINE, ACCOUNTS, SAR, RECONCILIATION})

LINEAGE = str(LAKE / "ops" / "lineage")
DBT_PROJECT = PROJECT / "dbt"
MARTS_DB = LAKE / "marts" / "aml.duckdb"


def _run_log(run_id: str | None = None):
    """One run identity per DAG run, shared by every task in it.

    Airflow's own run_id becomes the pipeline run_id, so an event in the log
    and a Delta commit made by that run both point back to a specific,
    inspectable DAG run in the UI.
    """
    from pipeline.events import RunLog

    return RunLog(LAKE / "events.jsonl", run_id=run_id)


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 1, 30, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["aml", "batch"],
    doc_md=__doc__,
)
def aml_daily_pipeline():
    @task
    def ingest_bronze(ds: str | None = None, run_id: str | None = None) -> dict:
        """Land the day's batch file into Bronze (schema-enforced, idempotent)."""
        from airflow.sdk.exceptions import AirflowSkipException

        from pipeline.bronze import ingest_batch
        from pipeline.session import build_spark

        batch_file = RAW / "batches" / f"batch_{ds}.csv"
        if not batch_file.exists():
            raise AirflowSkipException(f"no batch file for {ds} ({batch_file})")

        spark = build_spark(app_name=f"bronze-{ds}")
        try:
            return ingest_batch(spark, str(batch_file), BRONZE, CONTRACT, run_log=_run_log(run_id))
        finally:
            spark.stop()

    @task
    def build_silver(bronze_stats: dict, ds: str | None = None, run_id: str | None = None) -> dict:
        """Quality gates: route the day's rows into Silver or quarantine."""
        from pipeline.session import build_spark
        from pipeline.silver import process_batch, resolve_salt

        spark = build_spark(app_name=f"silver-{ds}")
        try:
            return process_batch(
                spark,
                batch_id=ds,
                bronze_path=BRONZE,
                silver_path=SILVER,
                quarantine_path=QUARANTINE,
                accounts_csv=str(RAW / "accounts.csv"),
                contract_path=CONTRACT,
                registry_path=REGISTRY,
                salt=resolve_salt(),
                run_log=_run_log(run_id),
            )
        finally:
            spark.stop()

    @task
    def publish_accounts(ds: str | None = None, run_id: str | None = None) -> dict:
        """Publish the masked account dimension the marts join against.

        Independent of the day's batch — it reads the account CSV, not Bronze —
        so it has no upstream. It was missing from this DAG entirely while the
        CLI wrote it, which left `silver.accounts` absent from any orchestrated
        lake and the dbt sources pointing at nothing.
        """
        from pipeline import dimensions
        from pipeline.session import build_spark
        from pipeline.silver import resolve_salt

        spark = build_spark(app_name=f"dimensions-{ds}")
        try:
            return dimensions.publish_accounts(
                spark,
                accounts_csv=str(RAW / "accounts.csv"),
                out_path=ACCOUNTS,
                registry_path=REGISTRY,
                salt=resolve_salt(),
                run_log=_run_log(run_id),
            )
        finally:
            spark.stop()

    @task
    def detect(silver_stats: dict, ds: str | None = None, run_id: str | None = None) -> list[dict]:
        """Re-run the four AML rules over full Silver history (idempotent overwrite)."""
        from pipeline.detection import run_detection
        from pipeline.session import build_spark

        spark = build_spark(app_name=f"detect-{ds}")
        try:
            return run_detection(spark, SILVER, SAR, DETECTION, run_log=_run_log(run_id))
        finally:
            spark.stop()

    @task
    def reconcile_lake(silver_stats: dict, ds: str | None = None, run_id: str | None = None) -> dict:
        """Control totals: bronze = silver + quarantine, rows and amounts."""
        from pipeline.reconciliation import reconcile
        from pipeline.session import build_spark

        spark = build_spark(app_name=f"reconcile-{ds}")
        try:
            rows = reconcile(spark, BRONZE, SILVER, QUARANTINE, RECONCILIATION, run_log=_run_log(run_id))
            broken = [r for r in rows if not (r["rows_ok"] and r["amounts_ok"])]
            if broken:
                raise ValueError(f"reconciliation broken for batches: {[r['batch_id'] for r in broken]}")
            return {"batches": len(rows), "all_ok": True}
        finally:
            spark.stop()

    @task
    def record_lineage(upstream: list, ds: str | None = None) -> dict:
        """Refresh ops.lineage from the transaction logs of every written table."""
        from pipeline.lineage import build_lineage, tables_in
        from pipeline.session import build_spark

        spark = build_spark(app_name=f"lineage-{ds}")
        try:
            tables = tables_in(LAKE)
            rows = build_lineage(spark, tables, LINEAGE).count()
            return {"tables": len(tables), "commits": rows}
        finally:
            spark.stop()

    @task
    def build_marts(upstream: list, ds: str | None = None) -> dict:
        """Rebuild the analyst marts in DuckDB over the Delta tables.

        `dbt build` runs the models *and* their tests, so a contract violation
        or a failed relationship fails the task rather than reaching a
        dashboard. Full rebuild every run, like detection: the marts aggregate
        all history, and an idempotent overwrite is what makes a retry safe.

        Runs in a **separate interpreter**, and that is forced rather than
        chosen: dbt-core cannot be installed beside Airflow 3.3. Airflow's
        constraints pin `isodate==0.7.2` and `pathspec==1.1.1`; dbt-common
        requires `isodate<0.7` and `pathspec<1.1`. Importing dbt in this
        process is not an option that happens to be untidy — it is an image
        that does not build. `AML_DBT_PYTHON` points at the venv the Dockerfile
        creates, falling back to this interpreter for a laptop run where dbt
        and Airflow happen to share an environment.
        """
        import subprocess
        import sys

        # dbt reads the lake location and its output database from the
        # environment, exactly as the Makefile and the test suite do — one way
        # of pointing dbt at a lake, not three.
        MARTS_DB.parent.mkdir(parents=True, exist_ok=True)
        env = {
            **os.environ,
            "AML_LAKE_DIR": str(LAKE),
            "AML_DUCKDB_PATH": str(MARTS_DB),
            "DBT_PROFILES_DIR": str(DBT_PROJECT),
        }
        # dbt writes target/ and logs/ next to the project by default. The
        # project is mounted read-only — models are code — so both go to the
        # lake instead. Without this the task dies on a permission error inside
        # the container while working fine on a developer's machine.
        result = subprocess.run(
            [
                os.environ.get("AML_DBT_PYTHON") or sys.executable,
                "-m",
                "dbt.cli.main",
                "--log-path",
                str(MARTS_DB.parent / "dbt_logs"),
                "build",
                "--project-dir",
                str(DBT_PROJECT),
                "--profiles-dir",
                str(DBT_PROJECT),
                "--target-path",
                str(MARTS_DB.parent / "dbt_target"),
            ],
            capture_output=True,
            text=True,
            env=env,
        )
        # dbt's own output is the useful diagnostic, so surface it into the
        # task log either way rather than only on failure.
        print(result.stdout[-8000:])
        if result.returncode != 0:
            print(result.stderr[-4000:])
            raise RuntimeError(f"dbt build failed (exit {result.returncode}); see task log above")
        return {"returncode": result.returncode}

    silver_stats = build_silver(ingest_bronze())
    accounts = publish_accounts()
    detected = detect(silver_stats)
    reconciled = reconcile_lake(silver_stats)
    # Lineage reads the Delta commits every other task just made. The marts are
    # DuckDB, so they contribute nothing to it and the two run independently.
    record_lineage([detected, reconciled])
    build_marts([detected, reconciled, accounts])


aml_daily_pipeline()
