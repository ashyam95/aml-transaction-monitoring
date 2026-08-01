"""Dedup has to look past the file a row arrived in.

Silver quarantines a replayed `txn_id` as `duplicate_txn`, keeping the first
copy. That check is a window partitioned by `txn_id` — but `process_batch`
filters Bronze to a single `batch_id` before the window ever runs, so for a long
time it compared each row only against rows from the *same daily file*.

Nothing caught it, because nothing could. The generator gave both copies of a
duplicate the same delivery date, so they always shared a file and the narrow
window was indistinguishable from a correct one. Once a replay can arrive a day
late (`duplicate_replay_delay_days`), five of six escape into Silver as two
independent transactions — and "zero loss" still holds, because both copies are
counted as legitimate rows rather than as one row and one reject.

The fix is a bounded lookback: compare against `txn_id`s ingested in earlier
batches, within a window. Two properties matter as much as the catch itself.

* **The seen-set is read from Bronze, not from Silver.** Bronze is the record of
  what arrived; Silver is a thing this function writes. Reading its own output
  would make reprocessing a batch depend on whether it had run before.
* **The window is bounded and therefore incomplete.** A replay older than the
  lookback is missed, on purpose, and the last test here says so out loud rather
  than leaving it to be discovered.
"""

from types import SimpleNamespace

import pytest

from datagen.config import config_from_dict
from datagen.profiles import dev_profile
from datagen.simulator import Simulator
from datagen.writers import write_outputs
from pipeline.bronze import ingest_all
from pipeline.silver import process_all

# Spelled out rather than imported from tests/conftest.py: a bare
# `from conftest import ...` resolves to whichever conftest is nearest on
# sys.path, which is a different file once the whole suite is collected.
CONTRACT = "config/schemas/bronze_transactions.json"
REGISTRY = "config/pii_registry.yaml"
SALT = "test-salt"

REPLAY_DELAY_DAYS = 1


@pytest.fixture(scope="module")
def crossed(spark, tmp_path_factory):
    """A lake whose replays arrive the day after the rows they copy.

    The duplicate rate is raised well above the profile default: at 0.001 a
    five-day test world yields one or two replays, and a test that can pass by
    accident on a sample of one is not evidence of anything.
    """
    profile = dev_profile()
    profile["seed"] = 11
    profile["simulation"] = {"start_date": "2026-01-01", "n_days": 5, "n_accounts": 30}
    profile["corruption"]["duplicate_replay_delay_days"] = REPLAY_DELAY_DAYS
    profile["corruption"]["rates"]["duplicate_txn"] = 0.02
    result = Simulator(config_from_dict(profile)).run()

    raw = tmp_path_factory.mktemp("dedup_raw")
    write_outputs(result, raw)
    root = tmp_path_factory.mktemp("dedup_lake")
    paths = SimpleNamespace(
        bronze=str(root / "bronze"),
        silver=str(root / "silver"),
        quarantine=str(root / "quarantine"),
        accounts=str(raw / "accounts.csv"),
    )
    ingest_all(spark, str(raw / "batches"), paths.bronze, CONTRACT)
    process_all(
        spark,
        bronze_path=paths.bronze,
        silver_path=paths.silver,
        quarantine_path=paths.quarantine,
        accounts_csv=paths.accounts,
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=SALT,
    )
    return SimpleNamespace(
        root=root,
        paths=paths,
        result=result,
        replayed={c.txn_id for c in result.corruptions if c.corruption_type == "duplicate_txn"},
    )


def table(spark, path):
    return spark.read.format("delta").load(path)


def reasons_by_id(spark, path) -> dict[str, set]:
    out: dict[str, set] = {}
    for row in table(spark, path).select("txn_id", "failure_reason").collect():
        out.setdefault(row["txn_id"], set()).update(row["failure_reason"].split(";"))
    return out


class TestTheFixtureActuallyCrossesAFileBoundary:
    """Guard the premise. If replays stop crossing files, every test below
    passes for the wrong reason — which is exactly how this bug survived."""

    def test_replays_were_injected(self, crossed):
        assert len(crossed.replayed) >= 5, (
            f"only {len(crossed.replayed)} replays; too few to conclude anything"
        )

    def test_at_least_one_replay_landed_in_a_later_file(self, spark, crossed):
        bronze = table(spark, crossed.paths.bronze)
        spread = (
            bronze.where(bronze.txn_id.isin(list(crossed.replayed)))
            .select("txn_id", "batch_id")
            .distinct()
            .groupBy("txn_id")
            .count()
            .where("count > 1")
            .count()
        )
        assert spread, "every replay still shares a file with its original"


class TestACrossFileReplayIsCaught:
    def test_every_replay_is_quarantined_as_a_duplicate(self, spark, crossed):
        found = reasons_by_id(spark, crossed.paths.quarantine)
        missed = [t for t in crossed.replayed if "duplicate_txn" not in found.get(t, set())]
        assert not missed, f"{len(missed)} replays reached Silver unflagged: {sorted(missed)[:5]}"

    def test_only_one_copy_of_each_replayed_id_reaches_silver(self, spark, crossed):
        silver = table(spark, crossed.paths.silver)
        counts = {
            row["txn_id"]: row["count"]
            for row in silver.where(silver.txn_id.isin(list(crossed.replayed)))
            .groupBy("txn_id")
            .count()
            .collect()
        }
        doubled = {t: n for t, n in counts.items() if n > 1}
        assert not doubled, f"the same transaction was counted twice: {doubled}"

    def test_the_copy_that_is_kept_is_the_one_that_arrived_first(self, spark, crossed):
        """First-seen wins, as in the single-file case. Which copy survives is
        not cosmetic: every balance and velocity rule reads Silver."""
        bronze, silver = table(spark, crossed.paths.bronze), table(spark, crossed.paths.silver)
        ids = list(crossed.replayed)
        earliest = {
            row["txn_id"]: row["first_batch"]
            for row in bronze.where(bronze.txn_id.isin(ids))
            .groupBy("txn_id")
            .agg({"batch_id": "min"})
            .withColumnRenamed("min(batch_id)", "first_batch")
            .collect()
        }
        for row in silver.where(silver.txn_id.isin(ids)).select("txn_id", "batch_id").collect():
            assert row["batch_id"] == earliest[row["txn_id"]], (
                f"{row['txn_id']} kept the replay and dropped the original"
            )


class TestNothingElseMoved:
    def test_zero_loss_still_holds(self, spark, crossed):
        bronze = table(spark, crossed.paths.bronze).count()
        silver = table(spark, crossed.paths.silver).count()
        quarantine = table(spark, crossed.paths.quarantine).count()
        assert bronze == silver + quarantine

    def test_no_clean_row_is_quarantined(self, spark, crossed):
        corrupted = {c.txn_id for c in crossed.result.corruptions}
        quarantined = {r["txn_id"] for r in table(spark, crossed.paths.quarantine).select("txn_id").collect()}
        assert quarantined <= corrupted

    def test_scenario_rows_all_survive(self, spark, crossed):
        silver_ids = {r["txn_id"] for r in table(spark, crossed.paths.silver).select("txn_id").collect()}
        for label in crossed.result.labels:
            assert set(label.txn_ids) <= silver_ids, f"{label.scenario_id} lost rows to dedup"


class TestReprocessingIsStable:
    """The seen-set comes from Bronze, and this is why.

    `process_batch` overwrites its own partition, so it can be re-run — after a
    failure, or to pick up a contract change. If the duplicate check read Silver
    or quarantine, the second run would see the first run's output and quarantine
    rows it had already accepted. Reading Bronze makes the answer a function of
    what arrived, not of what this function did last time.
    """

    def test_running_a_batch_twice_changes_nothing(self, spark, crossed):
        from pipeline.silver import process_batch

        batch_ids = sorted(
            r["batch_id"] for r in table(spark, crossed.paths.bronze).select("batch_id").distinct().collect()
        )
        target = batch_ids[-1]  # the batch most likely to hold replays

        def snapshot():
            return tuple(
                sorted(
                    map(
                        tuple,
                        table(spark, path).where(f"batch_id = '{target}'").select("txn_id").collect(),
                    )
                )
                for path in (crossed.paths.silver, crossed.paths.quarantine)
            )

        before = snapshot()
        process_batch(
            spark,
            batch_id=target,
            bronze_path=crossed.paths.bronze,
            silver_path=crossed.paths.silver,
            quarantine_path=crossed.paths.quarantine,
            accounts_csv=crossed.paths.accounts,
            contract_path=CONTRACT,
            registry_path=REGISTRY,
            salt=SALT,
        )
        assert snapshot() == before, "reprocessing a batch changed its output"


class TestDeliveryDoesNotChangeTheAnswer:
    """The invariant the rest of this file is really protecting.

    Which file a replay travelled in is an accident of the source system. Two
    copies in one extract and two copies in consecutive extracts are the same
    event reported twice, so Silver must not be able to tell them apart. Build
    the identical world twice — replays together, then replays a day apart — and
    the surviving transactions must match exactly.

    Before the lookback this failed loudly: the split world put five extra rows
    into Silver, each one a transaction counted twice by every downstream rule.
    """

    def test_silver_is_the_same_whether_or_not_replays_cross_files(self, spark, crossed, tmp_path_factory):
        profile = dev_profile()
        profile["seed"] = 11
        profile["simulation"] = {"start_date": "2026-01-01", "n_days": 5, "n_accounts": 30}
        profile["corruption"]["duplicate_replay_delay_days"] = 0
        profile["corruption"]["rates"]["duplicate_txn"] = 0.02

        raw = tmp_path_factory.mktemp("together_raw")
        write_outputs(Simulator(config_from_dict(profile)).run(), raw)
        root = tmp_path_factory.mktemp("together_lake")
        bronze, silver, quarantine = (str(root / n) for n in ("bronze", "silver", "quarantine"))
        ingest_all(spark, str(raw / "batches"), bronze, CONTRACT)
        process_all(
            spark,
            bronze_path=bronze,
            silver_path=silver,
            quarantine_path=quarantine,
            accounts_csv=str(raw / "accounts.csv"),
            contract_path=CONTRACT,
            registry_path=REGISTRY,
            salt=SALT,
        )

        def ids(path):
            return sorted(r["txn_id"] for r in table(spark, path).select("txn_id").collect())

        assert ids(silver) == ids(crossed.paths.silver)
        assert ids(quarantine) == ids(crossed.paths.quarantine)


class TestTheLookbackIsWhatDoesTheWork:
    """A bounded window is a deliberate incompleteness, so it gets a test.

    With the lookback switched off, the cross-file replays go straight back to
    being invisible. That is the old behaviour, stated rather than implied — and
    it pins the boundary: a replay older than `dedup_lookback_days` is missed.
    """

    def test_without_a_lookback_the_replays_escape(self, spark, crossed, tmp_path_factory):
        root = tmp_path_factory.mktemp("no_lookback")
        silver, quarantine = str(root / "silver"), str(root / "quarantine")
        process_all(
            spark,
            bronze_path=crossed.paths.bronze,
            silver_path=silver,
            quarantine_path=quarantine,
            accounts_csv=crossed.paths.accounts,
            contract_path=CONTRACT,
            registry_path=REGISTRY,
            salt=SALT,
            dedup_lookback_days=0,
        )
        found = reasons_by_id(spark, quarantine)
        escaped = [t for t in crossed.replayed if "duplicate_txn" not in found.get(t, set())]
        assert escaped, "the lookback is not what is catching these replays"
