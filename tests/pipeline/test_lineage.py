"""Provenance stamped into Delta commits, and point-in-time reconstruction.

Two properties are pinned here. First, every write the pipeline makes carries
machine-readable provenance *in the table's own transaction log* — so lineage
survives without a side-car database, and a new write path that forgets to
stamp fails a test. Second, time travel actually reconstructs an earlier
state, rather than being a claim made in a doc.
"""

from types import SimpleNamespace

import pytest
from pyspark.sql import functions as F

from pipeline import lineage
from pipeline.bronze import ingest_batch
from pipeline.events import RunLog

CONTRACT = "config/schemas/bronze_transactions.json"


@pytest.fixture(scope="module")
def full_run(spark, lake, detected):
    """The shared lake plus a reconciliation pass, so every stage is present."""
    from pipeline.reconciliation import reconcile

    root = lake.root
    recon_path = str(root / "gold" / "reconciliation")
    reconcile(
        spark,
        bronze_path=lake.paths.bronze,
        silver_path=lake.paths.silver,
        quarantine_path=lake.paths.quarantine,
        report_path=recon_path,
        run_log=RunLog(lake.paths.events, run_id="test-run"),
    )
    return SimpleNamespace(root=root, tables=lineage.tables_in(root), lake=lake)


@pytest.fixture(scope="module")
def lineage_rows(spark, full_run):
    rows = lineage.build_lineage(spark, full_run.tables, str(full_run.root / "ops" / "lineage"))
    return [row.asDict() for row in rows.collect()]


def test_run_ids_are_unique_per_run():
    assert lineage.new_run_id() != lineage.new_run_id()


def test_run_log_carries_a_run_id_into_every_event(tmp_path):
    log = RunLog(tmp_path / "events.jsonl", run_id="run-42")
    log.emit("something_happened", rows=3)
    import json

    record = json.loads((tmp_path / "events.jsonl").read_text().splitlines()[0])
    assert record["run_id"] == "run-42"


def test_commit_metadata_round_trips():
    meta = lineage.commit_metadata(
        run_id="r1", stage="bronze_ingest", batch_id="2026-01-02", source_file="b.csv"
    )
    parsed = lineage.parse_metadata(meta)
    assert parsed == {
        "run_id": "r1",
        "stage": "bronze_ingest",
        "batch_id": "2026-01-02",
        "source_file": "b.csv",
    }


def test_every_commit_carries_provenance(spark, full_run):
    """A write path that forgets to stamp userMetadata fails here."""
    for name, path in full_run.tables.items():
        history = lineage.table_history(spark, path).collect()
        assert history, f"{name} has no Delta history"
        for commit in history:
            parsed = lineage.parse_metadata(commit["userMetadata"])
            assert parsed.get("run_id"), f"{name} v{commit['version']} has no run_id"
            assert parsed.get("stage") in lineage.STAGES, f"{name} v{commit['version']} has an unknown stage"


def test_lineage_table_has_a_row_per_commit(spark, full_run, lineage_rows):
    commits = sum(len(lineage.table_history(spark, path).collect()) for path in full_run.tables.values())
    assert len(lineage_rows) == commits
    assert set(lineage.LINEAGE_COLUMNS) == set(lineage_rows[0])


def test_bronze_lineage_resolves_batch_and_source_file(lineage_rows, full_run):
    bronze = [r for r in lineage_rows if r["table"] == "bronze.transactions"]
    batch_files = sorted(p.name for p in (full_run.lake.raw_dir / "batches").glob("batch_*.csv"))
    assert sorted({r["source_file"] for r in bronze}) == batch_files
    for row in bronze:
        assert row["batch_id"] and row["batch_id"] in row["source_file"]


def test_every_stage_appears_in_the_lineage(lineage_rows):
    assert {r["stage"] for r in lineage_rows} == set(lineage.STAGES)


def test_rows_written_is_captured_from_the_commit_metrics(lineage_rows, full_run, spark):
    bronze = spark.read.format("delta").load(full_run.tables["bronze.transactions"])
    for row in [r for r in lineage_rows if r["table"] == "bronze.transactions"]:
        expected = bronze.where(F.col("batch_id") == row["batch_id"]).count()
        assert row["rows_written"] == expected


def test_reingest_adds_a_version_for_the_same_batch(spark, tmp_path, full_run):
    """Idempotent replace is still a new commit — provenance distinguishes them."""
    bronze_path = str(tmp_path / "bronze")
    batch = sorted((full_run.lake.raw_dir / "batches").glob("batch_*.csv"))[0]
    for run_id in ("run-a", "run-b"):
        ingest_batch(
            spark,
            str(batch),
            bronze_path,
            CONTRACT,
            run_log=RunLog(tmp_path / "events.jsonl", run_id=run_id),
        )

    rows = [
        row.asDict()
        for row in lineage.build_lineage(
            spark, {"bronze.transactions": bronze_path}, str(tmp_path / "ops" / "lineage")
        ).collect()
    ]
    assert len(rows) == 2
    assert {r["run_id"] for r in rows} == {"run-a", "run-b"}
    assert len({r["version"] for r in rows}) == 2
    assert {r["batch_id"] for r in rows} == {batch.stem.removeprefix("batch_")}


def test_read_as_of_reconstructs_the_earlier_state(spark, tmp_path, full_run):
    """The time-travel proof: version 0 still holds only the first batch."""
    bronze_path = str(tmp_path / "bronze-tt")
    batches = sorted((full_run.lake.raw_dir / "batches").glob("batch_*.csv"))[:2]
    for batch in batches:
        ingest_batch(spark, str(batch), bronze_path, CONTRACT, run_log=RunLog(tmp_path / "e.jsonl"))

    first_only = lineage.read_as_of(spark, bronze_path, version=0)
    current = spark.read.format("delta").load(bronze_path)
    assert first_only.select("batch_id").distinct().count() == 1
    assert current.select("batch_id").distinct().count() == 2
    assert first_only.count() < current.count()


def test_read_as_of_accepts_a_timestamp(spark, tmp_path, full_run):
    bronze_path = str(tmp_path / "bronze-ts")
    batch = sorted((full_run.lake.raw_dir / "batches").glob("batch_*.csv"))[0]
    ingest_batch(spark, str(batch), bronze_path, CONTRACT, run_log=RunLog(tmp_path / "e.jsonl"))
    committed_at = lineage.table_history(spark, bronze_path).collect()[0]["timestamp"]

    as_of = lineage.read_as_of(spark, bronze_path, timestamp=committed_at)
    assert as_of.count() == spark.read.format("delta").load(bronze_path).count()


def test_read_as_of_rejects_ambiguous_arguments(spark, tmp_path):
    with pytest.raises(ValueError):
        lineage.read_as_of(spark, str(tmp_path / "nowhere"), version=0, timestamp="2026-01-01")
