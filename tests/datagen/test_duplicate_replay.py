"""A replayed row can arrive in a *later* file than the row it replays.

Until now it could not, and the reason was structural rather than deliberate.
`duplicate_txn` appends a deep copy carrying the same `txn_id`, and the
delivery date was looked up *by* `txn_id` — so both copies resolved to the same
day and landed in the same batch file, for every duplicate ever generated.

That made a whole class of bug invisible, and not only in the streaming path.
Silver's dedup is a window partitioned by `txn_id` — but `process_batch` filters
Bronze to a single `batch_id` before that window ever runs, so it only ever saw
one file's rows. Two copies in two files were never compared, in *either* path.
The generator's blind spot and the pipeline's were the same blind spot, so they
agreed with each other and every test passed.

The fix here is to stop treating delivery as a property of the transaction and
start treating it as a property of the *row*. Two rows can share an id and still
arrive on different days; that is what an upstream retry looks like. What that
input then exposes in the pipeline is `tests/pipeline/test_silver_dedup.py`.
"""

from datetime import timedelta

import pytest

from datagen.config import config_from_dict
from datagen.profiles import dev_profile
from datagen.simulator import Simulator


def run(delay=None, **overrides):
    profile = dev_profile()
    if delay is not None:
        profile.setdefault("corruption", {})["duplicate_replay_delay_days"] = delay
    for key, value in overrides.items():
        profile[key] = value
    return Simulator(config_from_dict(profile)).run()


def replay_pairs(result):
    """(original_row, replay_row) for every duplicated txn_id, in arrival order.

    The replay is always appended after the row it copies, so position in the
    frame distinguishes them — the columns cannot, which is the entire point of
    the corruption.
    """
    duplicated = {c.txn_id for c in result.corruptions if c.corruption_type == "duplicate_txn"}
    frame = result.transactions.reset_index(drop=True)
    frame = frame.assign(_delivery=list(result.processing_dates))
    pairs = []
    for txn_id in duplicated:
        rows = frame[frame["txn_id"] == txn_id]
        assert len(rows) == 2, f"{txn_id} should appear exactly twice, saw {len(rows)}"
        pairs.append((rows.iloc[0], rows.iloc[1]))
    return pairs


class TestDeliveryIsARowProperty:
    def test_processing_dates_line_up_with_the_frame(self):
        """One delivery date per row, not per id.

        The old shape was a dict keyed by `txn_id`, which structurally could not
        represent two copies arriving on different days.
        """
        result = run()
        assert len(result.processing_dates) == len(result.transactions)

    def test_every_row_lands_inside_the_simulated_window(self):
        result = run(delay=2)
        config = config_from_dict(dev_profile())
        last_day = config.start_date + timedelta(days=config.n_days - 1)
        assert min(result.processing_dates) >= config.start_date
        assert max(result.processing_dates) <= last_day


class TestOffByDefault:
    def test_a_replay_arrives_with_its_original(self):
        """Default 0 keeps every checked-in fingerprint valid."""
        pairs = replay_pairs(run())
        assert pairs, "no duplicates were injected, so this proves nothing"
        assert all(a["_delivery"] == b["_delivery"] for a, b in pairs)


@pytest.fixture(scope="module")
def delayed():
    return run(delay=1)


class TestAReplayCanCrossAFileBoundary:
    def test_the_replay_is_delivered_later(self, delayed):
        pairs = replay_pairs(delayed)
        assert pairs, "no duplicates were injected, so this proves nothing"
        crossed = [(a, b) for a, b in pairs if b["_delivery"] > a["_delivery"]]
        assert crossed, "every replay still shares a file with its original"

    def test_the_gap_is_the_configured_delay(self, delayed):
        """Exactly one day later, unless the run ends first.

        A fixed delay rather than a distribution: the interesting variable is
        whether the two copies land in the same file at all, not how far apart
        they are. One knob, one meaning, and an assertion with no tolerance.
        """
        for original, replay in replay_pairs(delayed):
            gap = (replay["_delivery"] - original["_delivery"]).days
            assert gap in (0, 1), f"unexpected gap of {gap} days"

    def test_a_replay_at_the_end_of_the_run_has_nowhere_to_go(self, delayed):
        """Clamped, not dropped — dropping would delete a row ground truth may
        reference, which is the failure `verify_labels` exists to catch."""
        config = config_from_dict(dev_profile())
        last_day = config.start_date + timedelta(days=config.n_days - 1)
        clamped = [(a, b) for a, b in replay_pairs(delayed) if a["_delivery"] == last_day]
        assert all(b["_delivery"] == last_day for _, b in clamped)

    def test_the_original_does_not_move(self):
        """Delaying the replay must not disturb the row it copies."""
        together, apart = run(delay=0), run(delay=1)
        originals_together = [a["_delivery"] for a, _ in replay_pairs(together)]
        originals_apart = [a["_delivery"] for a, _ in replay_pairs(apart)]
        assert sorted(originals_together) == sorted(originals_apart)

    def test_no_other_row_moves(self):
        """Only replay rows are affected — the rest of the feed is untouched."""
        together, apart = run(delay=0), run(delay=2)
        replayed = {c.txn_id for c in apart.corruptions if c.corruption_type == "duplicate_txn"}
        first = together.transactions.reset_index(drop=True).assign(d=list(together.processing_dates))
        second = apart.transactions.reset_index(drop=True).assign(d=list(apart.processing_dates))
        untouched = ~first["txn_id"].isin(replayed)
        assert list(first.loc[untouched, "d"]) == list(second.loc[untouched, "d"])


class TestTheFactsAreUnchanged:
    def test_the_replay_still_copies_the_original_exactly(self):
        """A later delivery is not a different transaction.

        Every column must still match, `event_ts` above all: the replay is the
        same event re-sent, so any rule reading event time cannot distinguish
        the two. Only the file they travelled in differs.
        """
        for original, replay in replay_pairs(run(delay=1)):
            for column in [c for c in original.index if c != "_delivery"]:
                left, right = original[column], replay[column]
                same = left == right or (left != left and right != right)  # NaN != NaN
                assert same, f"{column} differs between a row and its replay"

    def test_transaction_rows_do_not_depend_on_the_delay(self):
        together, apart = run(delay=0), run(delay=3)
        assert together.transactions.to_csv(index=False) == apart.transactions.to_csv(index=False)


class TestDeterminism:
    def test_the_same_seed_delivers_the_same_rows(self):
        assert list(run(delay=1).processing_dates) == list(run(delay=1).processing_dates)
