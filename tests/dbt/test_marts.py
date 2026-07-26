"""The dbt layer is exercised against a real lake, not a mocked one.

Same principle as the pipeline suites: the generator builds the input, the
pipeline produces the Delta tables, and dbt runs over them — so a model that
references a column Spark stopped writing fails here rather than in someone's
notebook. `dbt build` runs the models *and* their schema tests, so a broken
relationship or a duplicate key surfaces as a failed pytest.
"""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = ROOT / "dbt"


def _dbt(command: str, lake_dir: Path, target_dir: Path, extra: list[str] | None = None):
    """Run a dbt command against a specific lake, isolated from the user's state."""
    env = {
        **os.environ,
        "AML_LAKE_DIR": str(lake_dir),
        "AML_DUCKDB_PATH": str(target_dir / "aml.duckdb"),
        "DBT_PROFILES_DIR": str(DBT_DIR),
    }
    result = subprocess.run(
        [
            # The interpreter running the tests, not a hardcoded .venv path:
            # CI installs into the runner's Python directly and has no .venv,
            # exactly as the Makefile's PYTHON fallback assumes.
            sys.executable,
            "-m",
            "dbt.cli.main",
            command,
            "--project-dir",
            str(DBT_DIR),
            "--target-path",
            str(target_dir / "target"),
            *(extra or []),
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=str(ROOT),
    )
    return result


@pytest.fixture(scope="module")
def built(lake, detected, tmp_path_factory):
    """Run the full dbt build once over the fixture lake."""
    target = tmp_path_factory.mktemp("dbt")
    # Reconciliation is a source for the data-quality mart.
    from pipeline.reconciliation import reconcile
    from pipeline.session import LOCAL_MASTER, build_spark

    spark = build_spark(app_name="dbt-fixture", master=LOCAL_MASTER)  # hermetic; see tests/conftest.py
    reconcile(
        spark,
        bronze_path=lake.paths.bronze,
        silver_path=lake.paths.silver,
        quarantine_path=lake.paths.quarantine,
        report_path=str(lake.root / "gold" / "reconciliation"),
    )

    result = _dbt("build", lake.root, target)
    assert result.returncode == 0, f"dbt build failed:\n{result.stdout}\n{result.stderr}"
    return {"target": target, "db": target / "aml.duckdb", "stdout": result.stdout, "lake": lake}


@pytest.fixture(scope="module")
def con(built):
    connection = duckdb.connect(str(built["db"]), read_only=True)
    yield connection
    connection.close()


def test_dbt_project_is_discoverable():
    assert (DBT_DIR / "dbt_project.yml").exists()
    assert (DBT_DIR / "profiles.yml").exists(), "profile is checked in so the project runs anywhere"


def test_every_mart_is_built_and_non_empty(con):
    marts = ["alerts_daily", "sar_candidates_enriched", "account_risk", "data_quality_daily"]
    built_tables = {row[0] for row in con.sql("SHOW TABLES").fetchall()}
    for mart in marts:
        assert mart in built_tables, f"{mart} was not built; got {sorted(built_tables)}"
        count = con.sql(f"SELECT count(*) FROM {mart}").fetchone()[0]
        assert count > 0, f"{mart} is empty"


def test_alerts_daily_totals_match_the_gold_table(con, built):
    """The mart must not invent or lose alerts."""
    lake = built["lake"]
    mart_total = con.sql("SELECT sum(alerts) FROM alerts_daily").fetchone()[0]
    source_total = con.sql(f"SELECT count(*) FROM delta_scan('{lake.root}/gold/sar_candidates')").fetchone()[
        0
    ]
    assert mart_total == source_total


def test_enriched_alerts_carry_account_attributes_but_no_raw_pii(con):
    columns = {row[0] for row in con.sql("DESCRIBE sar_candidates_enriched").fetchall()}
    assert {"account_id", "rule_id", "region", "persona"} <= columns
    assert "account_number" not in columns, "raw PII must not reach an analyst-facing mart"
    assert "name" not in columns, "raw PII must not reach an analyst-facing mart"


def test_account_risk_rolls_up_one_row_per_account(con):
    duplicates = con.sql(
        "SELECT count(*) FROM (SELECT account_id FROM account_risk GROUP BY 1 HAVING count(*) > 1)"
    ).fetchone()[0]
    assert duplicates == 0


def test_data_quality_mart_ties_out_with_the_quarantine_table(con, built):
    """Quarantine counts must equal what the pipeline actually rejected.

    Summed over distinct batches, not over rows: the mart is at (batch, reason)
    grain, so batch_quarantined repeats and a naive sum would double-count.
    """
    lake = built["lake"]
    mart_total = con.sql(
        "SELECT sum(batch_quarantined) FROM ("
        "  SELECT DISTINCT batch_date, batch_quarantined FROM data_quality_daily)"
    ).fetchone()[0]
    source_total = con.sql(f"SELECT count(*) FROM delta_scan('{lake.root}/silver/quarantine')").fetchone()[0]
    assert mart_total == source_total


def test_dbt_ships_a_lineage_manifest(built):
    """dbt's manifest is the model-level lineage graph — the thing `dbt docs` renders."""
    manifest = json.loads((built["target"] / "target" / "manifest.json").read_text())
    models = {name for name in manifest["nodes"] if name.startswith("model.aml")}
    assert models, "no models in the manifest"
    # Every mart must depend on something — a mart with no parents is a copy-paste error.
    for node_name, node in manifest["nodes"].items():
        if node_name.startswith("model.aml") and ".marts." in node_name.replace("/", "."):
            assert node["depends_on"]["nodes"], f"{node_name} has no upstream dependency"


@pytest.mark.skipif(shutil.which("git") is None, reason="git not available")
def test_no_duckdb_artifacts_are_committed():
    """The warehouse file is a build artifact, never a repo file."""
    tracked = subprocess.run(
        ["git", "ls-files"], capture_output=True, text=True, cwd=str(ROOT)
    ).stdout.splitlines()
    assert not [f for f in tracked if f.endswith(".duckdb")]
    assert not [f for f in tracked if "/target/" in f or f.startswith("dbt/target")]
