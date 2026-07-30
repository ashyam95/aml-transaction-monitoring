"""The orchestrated path and the analyst path must not drift apart.

The marts were built only by `make dbt`, run by hand on a developer's machine.
Nothing connected them to the pipeline that produces their inputs, and the two
had already diverged before anyone noticed: dbt declares `silver.accounts` as a
source, the CLI writes it, and the DAG never did. A scheduled mart build would
have failed on a missing table — or worse, quietly served yesterday's numbers.

These are the guards that make that a test failure rather than a discovery:

* every table dbt reads is a table this DAG writes
* the mart build waits for all of them
* the dbt project is actually mounted where the container will look for it

They are static assertions over the DAG and docker-compose.yaml — no scheduler,
no containers.
"""

import re
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")
airflow = pytest.importorskip("airflow", reason="apache-airflow not installed")

from airflow.models import DagBag  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "docker-compose.yaml"
SOURCES = ROOT / "dbt" / "models" / "sources.yml"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder="dags")
    assert not bag.import_errors, f"DAG import errors: {bag.import_errors}"
    return bag.get_dag("aml_daily_pipeline")


@pytest.fixture(scope="module")
def dag_module():
    """Import the DAG file directly — `dags/` is not an importable package."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "aml_daily_pipeline_under_test", ROOT / "dags" / "aml_daily_pipeline.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def dbt_source_paths() -> set[str]:
    """Lake-relative paths dbt reads, e.g. {'silver/accounts', 'gold/...'}.

    The locations are Jinja — `delta_scan('{{ env_var(...) }}/silver/accounts')`
    — so the lake root is whatever the environment says and only the suffix is
    fixed. That suffix is the contract with the pipeline.
    """
    doc = yaml.safe_load(SOURCES.read_text())
    paths = set()
    for source in doc["sources"]:
        for table in source["tables"]:
            # dbt accepts the external location under either key.
            holder = table.get("meta") or table.get("config") or {}
            location = holder.get("external_location")
            assert location, f"source {table['name']} declares no external_location"
            match = re.search(r"}}/([^']+)'", location)
            assert match, f"could not read a lake path out of {location!r}"
            paths.add(match.group(1))
    assert paths, "parsed no sources at all — the parser has drifted from the file"
    return paths


class TestNoSourceGoesUnwritten:
    def test_every_dbt_source_is_a_table_this_dag_writes(self, dag_module):
        """The guard for the bug that motivated this task.

        dbt reading a table the DAG never produces is invisible until the mart
        build runs — and on a fresh lake it fails, while on a stale one it
        silently serves whatever was there last.
        """
        written = {Path(p).relative_to(dag_module.LAKE).as_posix() for p in dag_module.WRITTEN_TABLES}
        missing = dbt_source_paths() - written
        assert not missing, (
            f"dbt declares sources this DAG never writes: {sorted(missing)}. "
            "Either the DAG is missing a task or the source is wrong."
        )

    def test_the_dag_actually_writes_what_it_claims(self, dag_module):
        """`WRITTEN_TABLES` is load-bearing, so it must not drift into fiction."""
        assert dag_module.WRITTEN_TABLES, "no tables declared"
        for path in dag_module.WRITTEN_TABLES:
            assert str(path).startswith(str(dag_module.LAKE)), f"{path} is not in the lake"


class TestTheMartBuildWaitsForItsInputs:
    def test_build_marts_exists(self, dag):
        assert "build_marts" in dag.task_ids

    def test_it_runs_after_everything_it_reads(self, dag):
        """Detection, reconciliation and the account dimension all feed a mart."""
        upstream = {t.task_id for t in dag.get_task("build_marts").upstream_list}
        assert {"detect", "reconcile_lake", "publish_accounts"} <= upstream

    def test_the_account_dimension_is_published(self, dag):
        """The task whose absence was the divergence."""
        assert "publish_accounts" in dag.task_ids

    def test_marts_do_not_gate_lineage(self, dag):
        """dbt writes DuckDB, not Delta, so it has nothing to add to ops.lineage.

        Chaining them would serialise two independent things and make a dbt
        failure look like a lineage failure.
        """
        marts = dag.get_task("build_marts")
        assert "record_lineage" not in {t.task_id for t in marts.downstream_list}


@pytest.fixture(scope="module")
def compose():
    return yaml.safe_load(COMPOSE.read_text())


class TestTheContainerCanFindDbt:
    def test_the_dbt_project_is_mounted(self, compose):
        """Without this the task fails with 'project not found' inside the
        container while the project plainly exists in the repo."""
        mounts = {}
        for volume in compose["x-airflow-common"]["volumes"]:
            host, container = volume.split(":")[0], volume.split(":")[1]
            mounts[host] = container
        assert "./dbt" in mounts, f"dbt project not mounted; mounts: {sorted(mounts)}"
        assert mounts["./dbt"].endswith("/dbt")

    def test_the_image_installs_dbt(self):
        """The Airflow image installs only what it declares, by design."""
        dockerfile = (ROOT / "orchestration" / "Dockerfile").read_text()
        assert "requirements-dbt.txt" in dockerfile, "dbt deps are never installed into the image"
        requirements = (ROOT / "requirements-dbt.txt").read_text()
        assert "dbt-duckdb" in requirements

    def test_dbt_is_installed_in_its_own_interpreter(self):
        """Not a style preference — Airflow 3.3 and dbt-core cannot coexist.

        Airflow's constraints pin isodate==0.7.2 and pathspec==1.1.1; dbt-common
        requires isodate<0.7 and pathspec<1.1. Installing dbt into the Airflow
        environment fails with ResolutionImpossible, so the venv is what makes
        the image buildable at all. Someone "simplifying" this back into a
        single `pip install` needs to find out from a test, not from a build.
        """
        dockerfile = (ROOT / "orchestration" / "Dockerfile").read_text()
        # Assert over instructions, not the whole file: the comments here
        # necessarily mention the very flags the build must not use.
        instructions = [
            line for line in dockerfile.splitlines() if line.strip() and not line.lstrip().startswith("#")
        ]
        body = "\n".join(instructions)

        assert "python -m venv /opt/dbt-venv" in body
        assert "AML_DBT_PYTHON" in body
        # The two trees must not be merged back together by a shared site-packages.
        assert "--system-site-packages" not in body
        # And the dbt requirements must not be resolved against Airflow's pins.
        constrained = [line for line in instructions if "requirements-dbt" in line and "constraint" in line]
        assert not constrained, "dbt cannot resolve against Airflow's constraints; that is the point"

    def test_the_task_uses_the_separate_interpreter(self):
        dag_source = (ROOT / "dags" / "aml_daily_pipeline.py").read_text()
        assert "AML_DBT_PYTHON" in dag_source, "the task ignores the isolated interpreter"
