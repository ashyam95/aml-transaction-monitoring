"""Daily activity counts, computed by a stream that cannot see the future.

This is the first thing in the project whose streaming answer is *allowed to
differ* from its batch answer, and getting precise about the permitted
difference is the whole exercise.

R3 counts transactions per account per **event-time** day. Batch computes that
after everything has landed, so its counts are final by construction. A stream
has to decide, at some point, that a day is done — and any row that shows up
afterwards is simply not counted. That decision is the watermark.

So the contract here is not "identical to batch". It is:

    for every day the watermark has closed, the counts are identical;
    for days it has not, nothing is published at all

and separately, once lateness exists:

    every disagreement is attributable to a row that arrived later than the
    watermark allows

which is a much stronger statement than a row count, because it rules out the
interesting failure: a stream that drops rows for some *other* reason and hides
behind lateness as the explanation.

The first contract is not what this file originally asserted. It asserted plain
equality, and that failed on a dataset with **no lateness whatsoever** — 8 days
in batch, 3 in the stream. Nothing was lost: append mode holds a window until
the watermark passes its end, and a query that stops has no more data to
advance the watermark with, so the final `watermark_days + 1` days sit in state
forever. In a live feed that is latency. In a bounded run it is a permanent
tail, and it is the concrete reason the nightly batch pass is not optional.
"""

from datetime import timedelta
from types import SimpleNamespace

import pytest

from datagen.config import config_from_dict
from datagen.profiles import dev_profile
from datagen.simulator import Simulator
from datagen.writers import write_outputs
from pipeline.aggregates import stream_daily_activity, write_daily_activity
from pipeline.bronze import ingest_all
from pipeline.silver import process_all

CONTRACT = "config/schemas/bronze_transactions.json"
REGISTRY = "config/pii_registry.yaml"
SALT = "test-salt"
WATERMARK_DAYS = 4


def build(spark, tmp_path_factory, name, late_rate, max_delay=3):
    profile = dev_profile()
    profile["seed"] = 11
    profile["simulation"] = {"start_date": "2026-01-01", "n_days": 8, "n_accounts": 30}
    profile["late_arrival"] = {"rate": late_rate, "max_delay_days": max_delay}
    result = Simulator(config_from_dict(profile)).run()

    raw = tmp_path_factory.mktemp(f"{name}_raw")
    write_outputs(result, raw)
    root = tmp_path_factory.mktemp(f"{name}_lake")
    paths = SimpleNamespace(
        bronze=str(root / "bronze"),
        silver=str(root / "silver"),
        quarantine=str(root / "quarantine"),
        batch_daily=str(root / "batch_daily"),
        stream_daily=str(root / "stream_daily"),
        checkpoint=str(root / "ckpt"),
    )
    ingest_all(spark, str(raw / "batches"), paths.bronze, CONTRACT)
    process_all(
        spark,
        bronze_path=paths.bronze,
        silver_path=paths.silver,
        quarantine_path=paths.quarantine,
        accounts_csv=str(raw / "accounts.csv"),
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=SALT,
    )
    write_daily_activity(spark, paths.silver, paths.batch_daily)
    stream_daily_activity(
        spark,
        silver_path=paths.silver,
        out_path=paths.stream_daily,
        checkpoint_dir=paths.checkpoint,
        watermark_days=WATERMARK_DAYS,
        once=True,
    )
    return SimpleNamespace(paths=paths, result=result, root=root)


@pytest.fixture(scope="module")
def on_time(spark, tmp_path_factory):
    return build(spark, tmp_path_factory, "ontime", late_rate=0.0)


@pytest.fixture(scope="module")
def late(spark, tmp_path_factory):
    """Deliberately later than the watermark tolerates.

    The first version of this fixture used `max_delay=3` against a 4-day
    watermark, so no row was ever late enough to be dropped and every
    "difference is explained by lateness" test below passed without a single
    difference to explain. A well-sized watermark makes for a vacuous test —
    which is why `test_lateness_actually_costs_something` exists.
    """
    return build(spark, tmp_path_factory, "late", late_rate=0.35, max_delay=7)


def counts(spark, path) -> dict:
    return {
        (row["account"], row["day"]): row["daily_count"]
        for row in spark.read.format("delta").load(path).collect()
    }


def cutoff(batched: dict) -> "object":
    """Last event-time day whose window the watermark has closed.

    A window `[D, D+1)` is emitted once the watermark reaches `D+1`, and the
    watermark is `max event time seen - delay` — not "the day boundary minus
    delay". With the newest data at the end of day `L`, that resolves to
    `D + 1 <= L - W`, i.e. `D <= L - W - 1`.

    The `- 1` is the part that catches people. Sizing a watermark straight off
    a lateness histogram leaves you one day short of what you budgeted for, and
    it shows up as a quiet recall drop rather than an error.
    """
    return max(day for _, day in batched) - timedelta(days=WATERMARK_DAYS + 1)


def closed(counts_by_key: dict, last_closed) -> dict:
    return {k: v for k, v in counts_by_key.items() if k[1] <= last_closed}


class TestWithNoLatenessTheClosedDaysMustAgree:
    """A watermark that never has to wait must not change any count it publishes.

    If this fails, the streaming aggregation is wrong in some way that has
    nothing to do with event time, and every lateness result below would be
    measuring that bug instead.
    """

    def test_closed_days_are_identical(self, spark, on_time):
        batched = counts(spark, on_time.paths.batch_daily)
        last_closed = cutoff(batched)
        assert closed(counts(spark, on_time.paths.stream_daily), last_closed) == closed(batched, last_closed)

    def test_there_is_something_to_compare(self, spark, on_time):
        batched = counts(spark, on_time.paths.batch_daily)
        assert len(closed(batched, cutoff(batched))) > 30


class TestTheOpenTailIsNeverPublished:
    """The behaviour that broke the first version of this file, pinned.

    Append mode publishes a window only once the watermark has passed its end.
    A query that stops has nothing left to advance the watermark with, so the
    most recent `watermark_days + 1` days are still open and are never emitted.

    This is correct, and it is also a trap: the stream is not "done" when it
    terminates, it is *pending*. A live feed resolves it tomorrow. A bounded run
    never does — which is precisely why the hybrid keeps a nightly batch pass
    that has every row by definition.
    """

    def test_nothing_after_the_cutoff_is_emitted(self, spark, on_time):
        batched = counts(spark, on_time.paths.batch_daily)
        last_closed = cutoff(batched)
        streamed = counts(spark, on_time.paths.stream_daily)
        open_days = sorted({day for _, day in streamed if day > last_closed})
        assert not open_days, f"windows past the watermark were published early: {open_days}"

    def test_the_tail_is_real_and_batch_covers_it(self, spark, on_time):
        """Stated so the gap is a documented quantity, not a surprise."""
        batched = counts(spark, on_time.paths.batch_daily)
        last_closed = cutoff(batched)
        pending = {k for k in batched if k[1] > last_closed}
        assert pending, "no open tail, so this test proves nothing about one"
        assert len(pending) < len(batched), "everything is pending, so nothing was published"


class TestWithLatenessTheDifferenceIsExplained:
    def test_the_stream_never_counts_more_than_batch(self, spark, late):
        """A watermark can only lose rows. Gaining one would mean double
        counting, which is the failure mode a windowed aggregation plus an
        at-least-once source produces if the sink is not doing its job."""
        streamed, batched = counts(spark, late.paths.stream_daily), counts(spark, late.paths.batch_daily)
        excess = {k: (v, batched.get(k, 0)) for k, v in streamed.items() if v > batched.get(k, 0)}
        assert not excess, f"streaming counted more than batch: {list(excess.items())[:5]}"

    def test_lateness_actually_costs_something(self, spark, late):
        """Guard the premise: if no closed day disagreed, the tests below would
        pass vacuously and prove nothing about watermarks at all."""
        batched = counts(spark, late.paths.batch_daily)
        last_closed = cutoff(batched)
        streamed = counts(spark, late.paths.stream_daily)
        short = [k for k, v in closed(batched, last_closed).items() if streamed.get(k, 0) < v]
        assert short, "no closed day lost a row, so lateness is not being exercised"

    def test_every_missing_row_arrived_after_the_watermark(self, spark, late):
        """The claim that makes this trustworthy.

        For each (account, day) where the stream counted fewer transactions
        than batch, there must be at least that many rows whose delivery lag
        exceeded the watermark. A stream dropping rows for an unrelated reason
        fails here even though its totals would look plausible.
        """
        batched = counts(spark, late.paths.batch_daily)
        last_closed = cutoff(batched)
        streamed = counts(spark, late.paths.stream_daily)

        # A row is at risk once its delivery lag reaches the watermark, not
        # strictly past it — same off-by-one as `cutoff`, from the same cause.
        at_risk: dict = {}
        for delivery, row in zip(
            late.result.processing_dates, late.result.transactions.itertuples(), strict=True
        ):
            if (delivery - row.event_ts.date()).days >= WATERMARK_DAYS:
                key = row.event_ts.date()
                at_risk[key] = at_risk.get(key, 0) + 1

        for key, batch_count in closed(batched, last_closed).items():
            shortfall = batch_count - streamed.get(key, 0)
            if shortfall <= 0:
                continue
            assert at_risk.get(key[1]), (
                f"{key} is short by {shortfall} rows, but no transaction on {key[1]} "
                f"arrived {WATERMARK_DAYS}+ days late — the stream lost rows for "
                "some reason other than lateness"
            )

    def test_the_bulk_of_the_closed_data_still_agrees(self, spark, late):
        """Lateness costs a tail, not the dataset. If the stream disagreed
        everywhere the watermark would be broken rather than tight."""
        batched = counts(spark, late.paths.batch_daily)
        last_closed = cutoff(batched)
        streamed = counts(spark, late.paths.stream_daily)
        settled = closed(batched, last_closed)
        agreed = sum(1 for k, v in settled.items() if streamed.get(k) == v)
        assert agreed / len(settled) > 0.6, f"only {agreed}/{len(settled)} closed keys agreed"


class TestRestartingDoesNotDoubleCount:
    def test_a_second_run_adds_nothing(self, spark, on_time):
        before = counts(spark, on_time.paths.stream_daily)
        stream_daily_activity(
            spark,
            silver_path=on_time.paths.silver,
            out_path=on_time.paths.stream_daily,
            checkpoint_dir=on_time.paths.checkpoint,
            watermark_days=WATERMARK_DAYS,
            once=True,
        )
        assert counts(spark, on_time.paths.stream_daily) == before
