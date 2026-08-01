"""Some transactions reach the bank later than they happened.

Until now every row landed in the batch for the day it occurred — the lag
between event time and arrival time was exactly zero, for every one of 50,156
rows. That made the whole event-time machinery untestable: a watermark that
never has to wait is a watermark you cannot evaluate.

Late arrival moves **only** the arrival. `event_ts` is what happened and never
changes; `processing_date` is when the bank saw it, and for a share of rows it
is pushed forward. The invariant that follows is the important one:

    late arrival must not change a single detection result

Every rule reads `event_ts` over full Silver history, so a batch pipeline
cannot tell the difference. Only a streaming reader — which cannot see the
future — is affected, which is exactly the point of introducing it.
"""

from collections import Counter

import pytest

from datagen.config import config_from_dict
from datagen.profiles import dev_profile
from datagen.simulator import Simulator


def run(**late_arrival):
    profile = dev_profile()
    if late_arrival:
        profile["late_arrival"] = late_arrival
    return Simulator(config_from_dict(profile)).run()


def lags(result) -> Counter:
    """How many days after the event each row was delivered.

    Rows whose `event_ts` was deliberately corrupted into the future are
    excluded. Their lag is hugely *negative* — the corruption pushes the event
    years ahead while the delivery date stays put — and mixing the two would
    conflate the exact pair of concepts this feature has to keep apart:
    corruption moves the event, lateness moves the delivery.
    """
    corrupted = {c.txn_id for c in result.corruptions if c.corruption_type == "future_timestamp"}
    return Counter(
        (result.processing_dates[row.txn_id] - row.event_ts.date()).days
        for row in result.transactions.itertuples()
        if row.txn_id not in corrupted
    )


class TestOffByDefault:
    def test_no_lateness_unless_asked(self):
        """The existing dataset must not move: fingerprints depend on it."""
        assert set(lags(run())) == {0}

    def test_a_zero_rate_is_the_same_as_absent(self):
        assert set(lags(run(rate=0.0, max_delay_days=3))) == {0}


class TestWhatLatenessLooksLike:
    @pytest.fixture(scope="class")
    def late(self):
        return run(rate=0.25, max_delay_days=4)

    def test_some_rows_arrive_late(self, late):
        observed = lags(late)
        assert set(observed) - {0}, "nothing was delayed"

    def test_most_rows_are_still_on_time(self, late):
        """At least `1 - rate`, and legitimately more.

        Clamping can only ever move a row *back* onto its own day: a
        transaction on the final simulated day has nowhere later to go, so
        "delayed" resolves to a zero lag. In the 7-day dev window with a
        4-day maximum that affects a large share of the tail, which is why the
        observed rate sits above the nominal one rather than at it.
        """
        observed = lags(late)
        on_time = observed[0] / sum(observed.values())
        assert on_time >= 0.75, f"more rows were delayed than the rate allows: {on_time:.0%}"
        assert on_time < 0.95, f"almost nothing was delayed: {on_time:.0%}"

    def test_delays_never_exceed_the_maximum(self, late):
        assert max(lags(late)) <= 4

    def test_delays_are_never_negative(self, late):
        """A negative lag would mean arriving before it happened — that is what
        the `future_timestamp` *corruption* means, and the two must not be
        confused."""
        assert min(lags(late)) >= 0

    def test_the_tail_decays(self, late):
        """Heavy-tailed, not uniform: one day late is common, four days rare.

        A uniform distribution would put p99 at the maximum and make choosing a
        watermark a non-question.
        """
        observed = lags(late)
        delayed = [observed.get(d, 0) for d in (1, 2, 3, 4)]
        assert delayed[0] > delayed[-1], f"tail did not decay: {delayed}"
        assert all(delayed), f"every delay length should occur at this rate: {delayed}"


class TestWhatMustNotChange:
    def test_event_times_are_untouched(self):
        """Late arrival is about delivery, never about what happened."""
        on_time = run()
        late = run(rate=0.5, max_delay_days=3)
        assert list(on_time.transactions["event_ts"]) == list(late.transactions["event_ts"])

    def test_no_row_is_lost(self):
        on_time = run()
        late = run(rate=0.5, max_delay_days=3)
        assert set(on_time.transactions["txn_id"]) == set(late.transactions["txn_id"])
        # Keyed by txn_id, and the duplicate_txn corruption replays a row under
        # the same id, so the frame is legitimately longer than this mapping.
        assert set(late.processing_dates) == set(late.transactions["txn_id"])

    def test_nothing_is_delivered_after_the_simulation_ends(self):
        """A row delayed past the window has nowhere to go.

        Dropping it would break ground truth — labels reference txn_ids, and
        `verify_labels` refuses a label whose transaction is absent. So the
        delay is clamped to the last day instead, and the pile-up is honest.
        """
        config = dev_profile()
        config["late_arrival"] = {"rate": 1.0, "max_delay_days": 5}
        parsed = config_from_dict(config)
        result = Simulator(parsed).run()

        last_day = parsed.start_date.fromordinal(parsed.start_date.toordinal() + parsed.n_days - 1)
        assert max(result.processing_dates.values()) <= last_day

    def test_labels_still_reference_present_transactions(self):
        """The invariant `verify_labels` enforces, restated at this level."""
        late = run(rate=0.5, max_delay_days=3)
        present = set(late.transactions["txn_id"])
        for label in late.labels:
            assert not [t for t in label.txn_ids if t not in present]


class TestDeterminism:
    def test_the_same_seed_delays_the_same_rows(self):
        first = run(rate=0.3, max_delay_days=3)
        second = run(rate=0.3, max_delay_days=3)
        assert first.processing_dates == second.processing_dates

    def test_a_different_seed_delays_different_rows(self):
        config = dev_profile()
        config["late_arrival"] = {"rate": 0.3, "max_delay_days": 3}
        a = Simulator(config_from_dict(config)).run()
        config["seed"] = config["seed"] + 1
        b = Simulator(config_from_dict(config)).run()
        assert a.processing_dates != b.processing_dates


class TestDetectionCannotTellTheDifference:
    """The claim that makes this feature safe to enable.

    Every rule reads `event_ts` over full Silver history, and late arrival
    moves only the delivery date. So a *batch* pipeline must produce byte-for-
    byte the same Silver rows either way — the file a row travelled in is not
    an input to any rule.

    If this ever fails, late arrival has leaked into the facts, and every
    comparison between the batch and streaming paths becomes meaningless
    because the two would no longer be looking at the same world.
    """

    def _facts(self, result):
        """Everything a rule could read, keyed so batch membership is invisible."""
        frame = result.transactions.sort_values("txn_id").reset_index(drop=True)
        return frame.to_csv(index=False)

    def test_the_transaction_facts_are_identical(self):
        assert self._facts(run()) == self._facts(run(rate=0.4, max_delay_days=3))

    def test_only_the_delivery_dates_differ(self):
        on_time, late = run(), run(rate=0.4, max_delay_days=3)
        moved = [
            txn_id for txn_id, day in late.processing_dates.items() if day != on_time.processing_dates[txn_id]
        ]
        assert moved, "nothing moved, so this proves nothing"
        assert len(moved) < len(late.processing_dates), "everything moved, which is not lateness"

    def test_the_answer_key_is_unchanged(self):
        """Same crimes, same accounts, same transactions — different post."""
        on_time, late = run(), run(rate=0.4, max_delay_days=3)
        assert [(x.scenario_id, x.account_ids, x.txn_ids) for x in on_time.labels] == [
            (x.scenario_id, x.account_ids, x.txn_ids) for x in late.labels
        ]
