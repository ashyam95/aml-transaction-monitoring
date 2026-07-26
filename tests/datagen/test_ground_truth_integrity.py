"""The answer key must never claim a transaction that isn't in the data.

The generator writes labels while inventing scenarios, and the Ledger then
replays everything in time order and drops any outbound transaction that would
overdraw its account. Nothing reconciled the two, so a dropped scenario
transaction left the answer key asserting an event that never happened — and
evaluation scored the detector as missing something it could not possibly see.

Two properties are pinned here: a drain takes a share of whatever the account
actually holds (so it cannot overdraw by construction), and the simulator
refuses to return a result whose labels outlive their transactions.
"""

from datetime import datetime, timedelta

import pytest

from datagen.config import config_from_dict
from datagen.models import Account, GroundTruthLabel, Transaction
from datagen.profiles import dev_profile
from datagen.simulator import LabelIntegrityError, Ledger, Simulator, verify_labels


def _account(account_id: str, opening: float) -> Account:
    return Account(
        account_id=account_id,
        customer_id="CUST000000",
        account_number="IBAN",
        name="Someone",
        persona="dormant_mule",
        opened_on=datetime(2025, 1, 1).date(),
        region="north",
        opening_balance=opening,
    )


def _txn(txn_id, ts, amount, orig, dest, fraction=None):
    return Transaction(
        txn_id=txn_id,
        event_ts=ts,
        txn_type="TRANSFER",
        amount=amount,
        orig_account=orig,
        dest_account=dest,
        orig_name="A",
        dest_name="B",
        channel="web",
        amount_fraction=fraction,
    )


class TestDrainSizedFromTheRealBalance:
    """A drain takes a share of what is *there*, not of a number guessed earlier."""

    def test_fraction_resolves_against_the_balance_at_that_moment(self):
        start = datetime(2026, 1, 1, 9, 0)
        accounts = [_account("ACC1", 100_000.0), _account("ACC2", 0.0)]
        spend = _txn("T1", start, 30_000.0, "ACC1", "ACC2")
        drain = _txn("T2", start + timedelta(days=1), None, "ACC1", "ACC2", fraction=0.97)

        kept = Ledger(accounts).stamp([spend, drain])

        assert len(kept) == 2, "the drain must survive; it can never overdraw"
        # 100,000 - 30,000 = 70,000 on hand, so the drain is 97% of 70,000.
        assert drain.amount == pytest.approx(67_900.0)
        assert drain.orig_balance_before == pytest.approx(70_000.0)

    def test_earlier_spending_cannot_drop_the_drain(self):
        """The old failure: spending ate the margin and the drain was deleted."""
        start = datetime(2026, 1, 1, 9, 0)
        accounts = [_account("ACC1", 100_000.0), _account("ACC2", 0.0)]
        # Spending far beyond any fixed margin a scenario could have reserved.
        heavy = [_txn(f"S{i}", start + timedelta(hours=i), 9_000.0, "ACC1", "ACC2") for i in range(10)]
        drain = _txn("T2", start + timedelta(days=1), None, "ACC1", "ACC2", fraction=0.98)

        kept = Ledger(accounts).stamp([*heavy, drain])

        assert drain in kept
        assert drain.amount == pytest.approx(0.98 * 10_000.0)

    def test_a_fixed_amount_still_drops_when_it_overdraws(self):
        """The overdraft rule itself is unchanged for ordinary transactions."""
        start = datetime(2026, 1, 1, 9, 0)
        accounts = [_account("ACC1", 100.0), _account("ACC2", 0.0)]
        too_big = _txn("T1", start, 5_000.0, "ACC1", "ACC2")

        assert Ledger(accounts).stamp([too_big]) == []


class TestLabelsCannotOutliveTheirTransactions:
    def test_verify_labels_rejects_a_label_with_a_missing_transaction(self):
        present = [_txn("T1", datetime(2026, 1, 1), 10.0, "ACC1", "ACC2")]
        label = GroundTruthLabel(
            scenario_id="draining-0",
            scenario_type="draining",
            account_ids=["ACC1"],
            txn_ids=["T1", "T-GONE"],
        )
        with pytest.raises(LabelIntegrityError, match="T-GONE"):
            verify_labels(present, [label])

    def test_verify_labels_accepts_a_fully_present_label(self):
        present = [_txn("T1", datetime(2026, 1, 1), 10.0, "ACC1", "ACC2")]
        label = GroundTruthLabel("s-0", "draining", ["ACC1"], ["T1"])
        verify_labels(present, [label])  # must not raise


def test_a_world_that_used_to_lose_drains_now_keeps_them():
    """Pressure case: a merchant-heavy world, a long run, several drains.

    Merchants pull payment *from* randomly chosen accounts, so over a long
    simulation a drained account is picked as somebody's customer again and
    again and keeps paying out. That background spending is what used to eat
    the margin a fixed drain amount had reserved weeks earlier, and the Ledger
    then dropped the drain as an overdraft while its label survived. Every
    labelled transaction must now exist.

    (Salary used to be the louder version of this — paid *from* a random
    account, four figures at a time. It comes from outside the bank now, so
    merchants are what remains, and what this configuration leans on.)
    """
    config = dev_profile()
    config["simulation"] = {"start_date": "2026-01-01", "n_days": 90, "n_accounts": 200}
    config["persona_mix"] = {
        "small_merchant": 0.5,
        "salaried_worker": 0.2,
        "casual_user": 0.2,
        "dormant_mule": 0.1,
    }
    config["scenarios"]["draining"]["count"] = 10
    # Small accumulations against a 99% drain leave a few hundred of margin,
    # while three months of merchant pulls take thousands. With the old
    # fixed-amount sizing this configuration loses drains; the assertion below
    # is what catches that, so these numbers are load-bearing.
    config["scenarios"]["draining"]["accumulation_amount_band"] = [0.02, 0.05]
    config["scenarios"]["draining"]["drain_fraction"] = [0.99, 0.99]

    result = Simulator(config_from_dict(config)).run()

    generated = {t.txn_id for t in result.transactions.itertuples()} | set(result.transactions["txn_id"])
    for label in result.labels:
        missing = [t for t in label.txn_ids if t not in generated]
        assert not missing, f"{label.scenario_id} references transactions that were dropped: {missing}"
