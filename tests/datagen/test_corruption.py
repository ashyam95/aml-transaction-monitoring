from datetime import datetime

import pytest

from datagen.corruption import CORRUPTIONS
from datagen.models import Transaction
from datagen.rng import RngFactory


def make_txns(n=50, with_balances=False):
    txns = [
        Transaction(
            txn_id=f"t{i}",
            event_ts=datetime(2026, 1, 1, 12, 0, 0),
            txn_type="TRANSFER",
            amount=100.0,
            orig_account=f"A{i}",
            dest_account=f"B{i}",
            orig_name="Alice Doe",
            dest_name="Bob Roe",
            channel="mobile",
        )
        for i in range(n)
    ]
    if with_balances:
        for t in txns:
            t.orig_balance_before, t.orig_balance_after = 500.0, 400.0
            t.dest_balance_before, t.dest_balance_after = 200.0, 300.0
    return txns


@pytest.fixture
def rng():
    return RngFactory(3).stream("corruption")


ALL_CORRUPTIONS = {
    "null_fields",
    "duplicate_txn",
    "nonpositive_amount",
    "future_timestamp",
    "unknown_account",
    "balance_break",
}


def test_expected_corruptions_registered():
    assert ALL_CORRUPTIONS <= set(CORRUPTIONS.names())


def test_every_strategy_respects_protection(rng):
    original = make_txns(20, with_balances=True)
    for name in ALL_CORRUPTIONS:
        txns = make_txns(20, with_balances=True)
        protected = {t.txn_id for t in txns}
        out, records = CORRUPTIONS.create(name).apply(txns, rate=1.0, protected=protected, rng=rng)
        assert records == [], f"{name} corrupted a protected row"
        assert out == original, f"{name} mutated a protected row"


def test_nonpositive_amount_makes_amounts_invalid(rng):
    txns = make_txns()
    out, records = CORRUPTIONS.create("nonpositive_amount").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert len(records) == len(txns)
    for r in records:
        assert r.field == "amount"
        victim = next(t for t in out if t.txn_id == r.txn_id)
        assert victim.amount <= 0


def test_nonpositive_amount_skips_null_amounts(rng):
    txns = make_txns(5)
    for t in txns:
        t.amount = None
    _, records = CORRUPTIONS.create("nonpositive_amount").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert records == []


def test_future_timestamp_pushes_events_forward(rng):
    txns = make_txns()
    original_ts = txns[0].event_ts
    out, records = CORRUPTIONS.create("future_timestamp").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert len(records) == len(txns)
    for r in records:
        assert r.field == "event_ts"
        victim = next(t for t in out if t.txn_id == r.txn_id)
        assert (victim.event_ts - original_ts).days >= 365


def test_unknown_account_breaks_referential_integrity(rng):
    txns = make_txns()
    real_ids = {t.orig_account for t in make_txns()} | {t.dest_account for t in make_txns()}
    out, records = CORRUPTIONS.create("unknown_account").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert len(records) == len(txns)
    for r in records:
        assert r.field in ("orig_account", "dest_account")
        victim = next(t for t in out if t.txn_id == r.txn_id)
        assert getattr(victim, r.field) not in real_ids
        assert getattr(victim, r.field) is not None


def test_balance_break_desynchronizes_balances(rng):
    txns = make_txns(with_balances=True)
    out, records = CORRUPTIONS.create("balance_break").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert len(records) == len(txns)
    for r in records:
        assert r.field in ("orig_balance_after", "dest_balance_after")
        victim = next(t for t in out if t.txn_id == r.txn_id)
        if r.field == "orig_balance_after":
            assert victim.orig_balance_after != victim.orig_balance_before - victim.amount
        else:
            assert victim.dest_balance_after != victim.dest_balance_before + victim.amount


def test_balance_break_skips_unstamped_txns(rng):
    txns = make_txns(5)  # balances all None
    _, records = CORRUPTIONS.create("balance_break").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert records == []


def test_rate_zero_touches_nothing(rng):
    txns = make_txns()
    out, records = CORRUPTIONS.create("null_fields").apply(txns, rate=0.0, protected=set(), rng=rng)
    assert records == []
    assert out == make_txns()


def test_rate_one_corrupts_and_logs_everything(rng):
    txns = make_txns()
    out, records = CORRUPTIONS.create("null_fields").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert len(records) == len(txns)
    corrupted_ids = {r.txn_id for r in records}
    assert corrupted_ids == {t.txn_id for t in txns}
    for r in records:
        assert r.corruption_type == "null_fields"
        assert r.field is not None
        victim = next(t for t in out if t.txn_id == r.txn_id)
        assert getattr(victim, r.field) is None


def test_protected_rows_are_never_touched(rng):
    txns = make_txns()
    protected = {"t0", "t1", "t2"}
    out, records = CORRUPTIONS.create("null_fields").apply(txns, rate=1.0, protected=protected, rng=rng)
    assert {r.txn_id for r in records} == {t.txn_id for t in make_txns()} - protected
    for t in out:
        if t.txn_id in protected:
            assert t == next(o for o in make_txns() if o.txn_id == t.txn_id)


def test_duplicate_txn_appends_same_id(rng):
    txns = make_txns(10)
    out, records = CORRUPTIONS.create("duplicate_txn").apply(txns, rate=1.0, protected=set(), rng=rng)
    assert len(out) == 20
    assert len(records) == 10
    ids = [t.txn_id for t in out]
    for r in records:
        assert ids.count(r.txn_id) == 2
