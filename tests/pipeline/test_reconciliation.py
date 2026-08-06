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


class TestTheCheckThatCatchesWhatTotalsCannot:
    """A third identity, because the first two are blind to one whole failure.

    `rows_ok` and `amounts_ok` are control totals: they prove Bronze's rows and
    amounts were *routed*, not altered. Neither can see a duplicate that
    survived into Silver, because a transaction accepted twice and a
    transaction accepted once plus its replay rejected produce identical
    totals. That is not a hypothetical — it is precisely how a per-file dedup
    window passed every reconciliation run for months.

    Silver's dedup lookback is deliberately bounded, so a replay older than the
    window is missed by design. The bound is a cost decision and a reasonable
    one; the missed row being *silent* is not. This is the backstop: one
    aggregation over one column, run once per pipeline run rather than once per
    batch, which is the affordable place to put a whole-table question.
    """

    def test_a_clean_lake_reports_no_duplicates(self, recon):
        for row in recon.rows:
            assert row["duplicates_ok"], f"batch {row['batch_id']} has duplicate rows: {row}"
            assert row["silver_duplicate_rows"] == 0

    def test_a_duplicate_that_reached_silver_is_reported(self, spark, lake, tmp_path):
        """Plant exactly the row a too-short lookback would have let through."""
        silver = spark.read.format("delta").load(lake.paths.silver)
        victim = silver.limit(1).collect()[0]
        polluted = str(tmp_path / "silver_with_dupe")
        silver.union(silver.where(silver.txn_id == victim["txn_id"])).write.format("delta").save(polluted)

        rows = reconcile(
            spark,
            bronze_path=lake.paths.bronze,
            silver_path=polluted,
            quarantine_path=lake.paths.quarantine,
            report_path=str(tmp_path / "recon_dupe"),
        )
        flagged = [r for r in rows if not r["duplicates_ok"]]
        assert flagged, "a transaction is in Silver twice and reconciliation said nothing"
        assert sum(r["silver_duplicate_rows"] for r in flagged) == 2, (
            "both copies count — neither is the legitimate one once dedup has failed"
        )

    def test_the_old_identities_stay_silent_about_it(self, spark, lake, tmp_path):
        """The point of adding a third check, stated as a test.

        Row and amount totals are computed from Silver itself, so a duplicated
        Silver row inflates the left and right sides of nothing — it simply
        makes `bronze_rows == silver_rows + quarantine_rows` false. Which means
        `rows_ok` *does* fire here. What it cannot do is say why, and it stays
        true in the real failure, where the duplicate arrived in Bronze too.
        """
        bronze = spark.read.format("delta").load(lake.paths.bronze)
        silver = spark.read.format("delta").load(lake.paths.silver)
        victim = silver.limit(1).collect()[0]
        clone = silver.where(silver.txn_id == victim["txn_id"])

        polluted_bronze = str(tmp_path / "bronze_with_dupe")
        polluted_silver = str(tmp_path / "silver_with_dupe2")
        bronze.union(bronze.where(bronze.txn_id == victim["txn_id"])).write.format("delta").save(
            polluted_bronze
        )
        silver.union(clone).write.format("delta").save(polluted_silver)

        rows = reconcile(
            spark,
            bronze_path=polluted_bronze,
            silver_path=polluted_silver,
            quarantine_path=lake.paths.quarantine,
            report_path=str(tmp_path / "recon_both"),
        )
        assert all(r["rows_ok"] for r in rows), "premise broken: totals should still balance"
        assert all(r["amounts_ok"] for r in rows), "premise broken: amounts should still balance"
        assert not all(r["duplicates_ok"] for r in rows), "the new check missed it too"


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
