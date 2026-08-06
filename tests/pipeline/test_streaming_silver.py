"""Silver, fed by a stream over Bronze instead of a loop over batch ids.

The equivalence test comes first, as it did for Bronze: if the two paths
disagree there is nothing else worth comparing. What is different here is
*why* the streaming version is shaped the way it is.

Bronze could be streamed row-at-a-time because it only attaches audit columns —
no cross-row logic, so nothing narrows. Silver has two things scoped to a whole
batch: the first-seen dedup window, and the `replaceWhere batch_id = ...` write.
Hand `foreachBatch` an arbitrary slice of rows and both quietly break — a day's
rows split across two micro-batches would dedup within each half, which is the
defect that took a generator fix and a lookback join to remove. Re-creating it
one level down, inside the thing built to avoid it, would be a poor trade.

So the stream carries *notification*, not data: each micro-batch is reduced to
the set of `batch_id`s it touched, and each of those is processed whole. The
cost is that a batch arriving across several micro-batches is processed more
than once. `replaceWhere` makes that converge rather than accumulate, and
`TestABatchArrivingInPiecesConverges` pins it.
"""

from types import SimpleNamespace

import pytest

from datagen.config import config_from_dict
from datagen.profiles import dev_profile
from datagen.simulator import Simulator
from datagen.writers import write_outputs
from pipeline.bronze import ingest_all
from pipeline.silver import process_all
from pipeline.streaming import stream_silver

CONTRACT = "config/schemas/bronze_transactions.json"
REGISTRY = "config/pii_registry.yaml"
SALT = "test-salt"


@pytest.fixture(scope="module")
def world(spark, tmp_path_factory):
    """Bronze built once, plus the batch Silver to compare against.

    Replays arrive a day late so the cross-file dedup path is exercised — the
    whole reason this equivalence is worth asserting rather than assuming.
    """
    profile = dev_profile()
    profile["seed"] = 11
    profile["simulation"] = {"start_date": "2026-01-01", "n_days": 5, "n_accounts": 30}
    profile["corruption"]["duplicate_replay_delay_days"] = 1
    profile["corruption"]["rates"]["duplicate_txn"] = 0.02
    result = Simulator(config_from_dict(profile)).run()

    raw = tmp_path_factory.mktemp("ss_raw")
    write_outputs(result, raw)
    root = tmp_path_factory.mktemp("ss_lake")
    bronze = str(root / "bronze")
    ingest_all(spark, str(raw / "batches"), bronze, CONTRACT)

    looped = SimpleNamespace(silver=str(root / "b_silver"), quarantine=str(root / "b_quarantine"))
    process_all(
        spark,
        bronze_path=bronze,
        silver_path=looped.silver,
        quarantine_path=looped.quarantine,
        accounts_csv=str(raw / "accounts.csv"),
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=SALT,
    )
    return SimpleNamespace(
        bronze=bronze,
        accounts=str(raw / "accounts.csv"),
        looped=looped,
        result=result,
        replayed={c.txn_id for c in result.corruptions if c.corruption_type == "duplicate_txn"},
    )


def run_stream(spark, world, root, **kwargs):
    silver, quarantine = str(root / "silver"), str(root / "quarantine")
    stream_silver(
        spark,
        bronze_path=world.bronze,
        silver_path=silver,
        quarantine_path=quarantine,
        accounts_csv=world.accounts,
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=SALT,
        checkpoint_dir=str(root / "ckpt"),
        once=True,
        **kwargs,
    )
    return SimpleNamespace(silver=silver, quarantine=quarantine)


def cells(spark, path, ignore=("processed_at", "run_id")):
    """Every value of every row, ordered — not just counts and column names.

    A shape-only comparison is how the timestamp-stability bug survived: it
    checked columns and row counts and passed while the bytes differed.
    """
    frame = spark.read.format("delta").load(path)
    columns = sorted(c for c in frame.columns if c not in ignore)
    return sorted(tuple(str(row[c]) for c in columns) for row in frame.select(*columns).collect())


@pytest.fixture(scope="module")
def streamed(spark, world, tmp_path_factory):
    return run_stream(spark, world, tmp_path_factory.mktemp("ss_streamed"))


class TestTheStreamAgreesWithTheLoop:
    def test_silver_is_identical_cell_for_cell(self, spark, world, streamed):
        assert cells(spark, streamed.silver) == cells(spark, world.looped.silver)

    def test_quarantine_is_identical_cell_for_cell(self, spark, world, streamed):
        """Including `failure_reason`, which is where a narrowed dedup shows up:
        the streaming path would simply stop emitting `duplicate_txn`."""
        assert cells(spark, streamed.quarantine) == cells(spark, world.looped.quarantine)

    def test_the_cross_file_replays_are_still_caught(self, spark, world, streamed):
        """Stated separately from the equivalence, because equivalence would
        also hold if *both* paths missed them."""
        found = {
            row["txn_id"]
            for row in spark.read.format("delta")
            .load(streamed.quarantine)
            .select("txn_id", "failure_reason")
            .collect()
            if "duplicate_txn" in row["failure_reason"].split(";")
        }
        assert world.replayed, "no replays injected, so this proves nothing"
        assert world.replayed <= found, f"streaming Silver missed {sorted(world.replayed - found)[:5]}"


class TestRestartingDoesNotDuplicate:
    def test_a_second_run_over_the_same_bronze_adds_nothing(self, spark, world, tmp_path_factory):
        """Two mechanisms have to agree here, and it is worth knowing which.

        The checkpoint stops the stream re-reading Bronze rows it has already
        seen. `replaceWhere` stops a reprocessed batch from appending a second
        copy. Either alone would pass this test; both are present because
        neither covers the other's failure.
        """
        root = tmp_path_factory.mktemp("ss_restart")
        first = run_stream(spark, world, root)
        before = cells(spark, first.silver)

        stream_silver(
            spark,
            bronze_path=world.bronze,
            silver_path=first.silver,
            quarantine_path=first.quarantine,
            accounts_csv=world.accounts,
            contract_path=CONTRACT,
            registry_path=REGISTRY,
            salt=SALT,
            checkpoint_dir=str(root / "ckpt"),
            once=True,
        )
        assert cells(spark, first.silver) == before


class TestABatchArrivingInPiecesConverges:
    """The cost of processing whole batches, made explicit.

    A batch_id spread over several micro-batches is processed more than once.
    That is wasted work, and it is *safe* work: `replaceWhere` rebuilds the
    partition from Bronze each time rather than appending to it, so the answer
    converges instead of accumulating. Forcing one file per trigger against a
    multi-file Bronze is the closest thing to a trickling feed a test can stage.
    """

    def test_row_counts_do_not_inflate(self, spark, world, tmp_path_factory):
        root = tmp_path_factory.mktemp("ss_trickle")
        trickled = run_stream(spark, world, root, max_files_per_trigger=1)
        assert cells(spark, trickled.silver) == cells(spark, world.looped.silver)
        assert cells(spark, trickled.quarantine) == cells(spark, world.looped.quarantine)
