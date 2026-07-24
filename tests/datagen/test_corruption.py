from datetime import datetime

import pytest

from datagen.corruption import CORRUPTIONS
from datagen.models import Transaction
from datagen.rng import RngFactory


def make_txns(n=50):
    return [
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


@pytest.fixture
def rng():
    return RngFactory(3).stream("corruption")


def test_expected_corruptions_registered():
    assert {"null_fields", "duplicate_txn"} <= set(CORRUPTIONS.names())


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
