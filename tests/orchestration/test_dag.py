"""Structure tests for the Airflow DAG.

These need apache-airflow installed (see requirements-airflow.txt); they skip
cleanly where it isn't. They validate the DAG the way Airflow's scheduler
would — import it, then assert the shape — without running any tasks.
"""

import pytest

airflow = pytest.importorskip("airflow", reason="apache-airflow not installed")

from airflow.models import DagBag  # noqa: E402

EXPECTED_TASKS = {
    "ingest_bronze",
    "build_silver",
    "publish_accounts",
    "detect",
    "reconcile_lake",
    "record_lineage",
    "build_marts",
}


@pytest.fixture(scope="module")
def dagbag():
    bag = DagBag(dag_folder="dags")
    assert not bag.import_errors, f"DAG import errors: {bag.import_errors}"
    return bag


@pytest.fixture(scope="module")
def dag(dagbag):
    dag = dagbag.get_dag("aml_daily_pipeline")
    assert dag is not None, f"aml_daily_pipeline not found; dags: {list(dagbag.dags)}"
    return dag


def test_tasks_and_dependencies(dag):
    assert set(dag.task_ids) == EXPECTED_TASKS
    ingest = dag.get_task("ingest_bronze")
    silver = dag.get_task("build_silver")
    assert {t.task_id for t in ingest.downstream_list} == {"build_silver"}
    # Detection and reconciliation both wait for Silver, run independently.
    assert {t.task_id for t in silver.downstream_list} == {"detect", "reconcile_lake"}
    # Lineage reads the commits every other task made; the marts read the
    # tables. Both are terminal and independent of each other.
    lineage = dag.get_task("record_lineage")
    assert {t.task_id for t in lineage.upstream_list} == {"detect", "reconcile_lake"}
    assert not lineage.downstream_list
    marts = dag.get_task("build_marts")
    assert not marts.downstream_list
    # The account dimension reads the account CSV, not Bronze, so it starts
    # immediately rather than waiting on the day's batch.
    assert not dag.get_task("publish_accounts").upstream_list


def test_daily_replay_over_the_simulated_month(dag):
    # "@daily" resolves to a cron-based timetable in Airflow 3.
    assert type(dag.timetable).__name__ == "CronTriggerTimetable"
    assert dag.start_date.isoformat().startswith("2026-01-01")
    assert dag.end_date is not None and dag.end_date.isoformat().startswith("2026-01-30")
    assert dag.catchup is True, "backfill over the simulated month is the point"
    assert dag.max_active_runs == 1, "daily runs must process batches in order"


def test_tasks_retry(dag):
    for task_id in EXPECTED_TASKS:
        assert dag.get_task(task_id).retries >= 1, f"{task_id} has no retry policy"
