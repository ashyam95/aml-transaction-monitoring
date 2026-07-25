import json
from types import SimpleNamespace

import pytest

from pipeline.reconciliation import reconcile


@pytest.fixture(scope="module")
def recon(spark, lake):
    report_path = str(lake.paths.bronze).replace("bronze/transactions", "gold/reconciliation")
    rows = reconcile(
        spark,
        bronze_path=lake.paths.bronze,
        silver_path=lake.paths.silver,
        quarantine_path=lake.paths.quarantine,
        report_path=report_path,
        run_log=None,
    )
    return SimpleNamespace(rows=rows, report_path=report_path, lake=lake)


def test_one_row_per_batch(recon):
    assert len(recon.rows) == len(recon.lake.silver_stats)
    assert {r["batch_id"] for r in recon.rows} == {s["batch_id"] for s in recon.lake.silver_stats}


def test_zero_loss_every_batch(recon):
    for row in recon.rows:
        assert row["rows_ok"], f"batch {row['batch_id']} lost rows: {row}"
        assert row["bronze_rows"] == row["silver_rows"] + row["quarantine_rows"]


def test_amount_sums_tie_out(recon):
    for row in recon.rows:
        assert row["amounts_ok"], f"batch {row['batch_id']} amounts drifted: {row}"


def test_report_persisted_as_delta_and_idempotent(spark, recon):
    df = spark.read.format("delta").load(recon.report_path)
    assert df.count() == len(recon.rows)
    reconcile(
        spark,
        bronze_path=recon.lake.paths.bronze,
        silver_path=recon.lake.paths.silver,
        quarantine_path=recon.lake.paths.quarantine,
        report_path=recon.report_path,
    )
    assert spark.read.format("delta").load(recon.report_path).count() == len(recon.rows)


def test_reconciliation_narrates(spark, lake, tmp_path):
    from pipeline.events import RunLog

    events_path = tmp_path / "events.jsonl"
    reconcile(
        spark,
        bronze_path=lake.paths.bronze,
        silver_path=lake.paths.silver,
        quarantine_path=lake.paths.quarantine,
        report_path=str(tmp_path / "recon"),
        run_log=RunLog(events_path),
    )
    events = [json.loads(line) for line in events_path.read_text().splitlines()]
    assert events[-1]["event"] == "reconciliation_completed"
    assert events[-1]["all_ok"] is True
    assert events[-1]["batches"] == len(lake.silver_stats)
