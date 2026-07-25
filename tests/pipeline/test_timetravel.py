"""The point-in-time demo is user-facing output, so its shape is pinned here.

The reconstruction logic itself lives in pipeline.lineage and is tested in
test_lineage.py; what these cover is the presentation: history in the order a
human reads it, unstamped commits degrading gracefully, and the failure mode
when there is nothing to reconstruct.
"""

import pytest

from pipeline import timetravel
from pipeline.bronze import ingest_batch
from pipeline.events import RunLog

CONTRACT = "config/schemas/bronze_transactions.json"


@pytest.fixture(scope="module")
def two_version_lake(spark, lake, tmp_path_factory):
    """A lake root whose bronze table has two commits, from two named runs."""
    root = tmp_path_factory.mktemp("timetravel")
    batches = sorted((lake.raw_dir / "batches").glob("batch_*.csv"))[:2]
    for index, batch in enumerate(batches):
        ingest_batch(
            spark,
            str(batch),
            str(root / "bronze" / "transactions"),
            CONTRACT,
            run_log=RunLog(root / "events.jsonl", run_id=f"run-{index}"),
        )
    return root


def test_commits_read_oldest_first_with_provenance_resolved(spark, two_version_lake):
    history = timetravel.commits(spark, str(two_version_lake / "bronze" / "transactions"))
    assert [row["version"] for row in history] == [0, 1]
    assert [row["run_id"] for row in history] == ["run-0", "run-1"]
    assert all(row["stage"] == "bronze_ingest" for row in history)
    assert all(row["rows_written"] > 0 for row in history)


def test_unstamped_commits_degrade_gracefully(spark, tmp_path):
    """A table written by something other than this pipeline still renders."""
    path = str(tmp_path / "external")
    spark.range(3).write.format("delta").save(path)

    history = timetravel.commits(spark, path)
    assert len(history) == 1
    assert history[0]["run_id"] == "—" and history[0]["stage"] == "—"
    assert history[0]["batch_id"] is None


def test_missing_table_says_how_to_produce_it(tmp_path):
    with pytest.raises(SystemExit) as excinfo:
        timetravel.main([str(tmp_path), "gold.sar_candidates"])
    assert "make pipeline" in str(excinfo.value)


def test_reconstruction_reports_then_and_now(spark, two_version_lake, capsys):
    timetravel.main([str(two_version_lake), "bronze.transactions"], spark=spark)

    printed = capsys.readouterr().out
    assert "bronze_ingest" in printed and "run-0" in printed
    assert "As of version 0" in printed
    assert "VACUUM" in printed, "the retention caveat is part of the lesson"
    assert not spark._jsparkSession.sparkContext().isStopped(), "a borrowed session must survive"


def test_identical_versions_are_explained_rather_than_left_ambiguous(spark, tmp_path, lake, capsys):
    """Reprocessing the same input yields two versions with the same content.

    The reconstruction is correct but shows no difference, which reads as a
    broken demo unless the output says why.
    """
    root = tmp_path / "reprocessed"
    batch = sorted((lake.raw_dir / "batches").glob("batch_*.csv"))[0]
    for run in ("first", "second"):
        ingest_batch(
            spark,
            str(batch),
            str(root / "bronze" / "transactions"),
            CONTRACT,
            run_log=RunLog(root / "events.jsonl", run_id=run),
        )

    timetravel.main([str(root), "bronze.transactions"], spark=spark)

    printed = capsys.readouterr().out
    assert "identical" in printed.lower()
    assert "same inputs" in printed, "the output must say why nothing changed"


def test_single_version_table_says_there_is_nothing_to_compare(spark, tmp_path, lake, capsys):
    root = tmp_path / "one-version"
    batch = sorted((lake.raw_dir / "batches").glob("batch_*.csv"))[0]
    ingest_batch(
        spark,
        str(batch),
        str(root / "bronze" / "transactions"),
        CONTRACT,
        run_log=RunLog(root / "events.jsonl"),
    )

    timetravel.main([str(root), "bronze.transactions"], spark=spark)
    assert "nothing earlier to reconstruct" in capsys.readouterr().out
