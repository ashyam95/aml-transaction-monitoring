from datetime import timedelta
from itertools import pairwise

import pytest

from datagen.customers import build_population
from datagen.rng import RngFactory
from datagen.scenarios import SCENARIOS


@pytest.fixture
def injection(small_config):
    rngf = RngFactory(small_config.seed)
    accounts = build_population(small_config, rngf).accounts
    scenario = SCENARIOS.create("structuring")
    params = small_config.scenarios["structuring"].params
    txns, label = scenario.inject(
        scenario_id="structuring-0",
        accounts=accounts,
        config=small_config,
        params=params,
        rng=rngf.stream("scenario:structuring:0"),
    )
    return small_config, params, txns, label


def test_structuring_is_registered():
    assert "structuring" in SCENARIOS.names()


def test_txn_count_within_bounds(injection):
    _, params, txns, _ = injection
    assert params["min_txns"] <= len(txns) <= params["max_txns"]


def test_amounts_inside_band_below_threshold(injection):
    config, params, txns, _ = injection
    lo, hi = params["amount_band"]
    for t in txns:
        assert lo * config.reporting_threshold <= t.amount <= hi * config.reporting_threshold
        assert t.amount < config.reporting_threshold


def test_all_deposits_to_one_account_inside_window(injection):
    _, params, txns, _ = injection
    dests = {t.dest_account for t in txns}
    assert len(dests) == 1
    times = sorted(t.event_ts for t in txns)
    assert times[-1] - times[0] <= timedelta(hours=params["window_hours"])


def test_label_covers_exactly_the_injected_txns(injection):
    _, _, txns, label = injection
    assert label.scenario_type == "structuring"
    assert set(label.txn_ids) == {t.txn_id for t in txns}
    assert set(label.account_ids) == {t.dest_account for t in txns}
    assert "k" in label.params or "n_txns" in label.params


def _inject(name, small_config, scenario_index=0):
    rngf = RngFactory(small_config.seed)
    accounts = build_population(small_config, rngf).accounts
    return SCENARIOS.create(name).inject(
        scenario_id=f"{name}-{scenario_index}",
        accounts=accounts,
        config=small_config,
        params=small_config.scenarios[name].params,
        rng=rngf.stream(f"scenario:{name}:{scenario_index}"),
    )


class TestLayering:
    def test_registered(self):
        assert "layering" in SCENARIOS.names()

    def test_chain_shape(self, small_config):
        txns, _ = _inject("layering", small_config)
        params = small_config.scenarios["layering"].params
        assert txns[0].txn_type == "CASH_IN"
        assert txns[-1].txn_type == "CASH_OUT"
        transfers = txns[1:-1]
        assert all(t.txn_type == "TRANSFER" for t in transfers)
        assert params["min_depth"] <= len(transfers) <= params["max_depth"]

    def test_each_hop_forwards_band_fraction_of_what_it_received(self, small_config):
        txns, _ = _inject("layering", small_config)
        lo, hi = small_config.scenarios["layering"].params["forward_fraction"]
        for prev, hop in pairwise(txns):
            assert lo <= hop.amount / prev.amount <= hi

    def test_chain_is_connected_through_distinct_accounts(self, small_config):
        txns, label = _inject("layering", small_config)
        for prev, hop in pairwise(txns):
            assert hop.orig_account == prev.dest_account
        chain = [t.dest_account for t in txns[:-1]]
        assert len(set(chain)) == len(chain)
        assert set(label.account_ids) == set(chain)

    def test_hops_are_fast_and_ordered(self, small_config):
        txns, _ = _inject("layering", small_config)
        max_delay = small_config.scenarios["layering"].params["max_hop_delay_minutes"]
        for prev, hop in pairwise(txns):
            gap = (hop.event_ts - prev.event_ts).total_seconds()
            assert 0 < gap <= max_delay * 60

    def test_label_covers_all_txns(self, small_config):
        txns, label = _inject("layering", small_config)
        assert label.scenario_type == "layering"
        assert set(label.txn_ids) == {t.txn_id for t in txns}


class TestVelocityBurst:
    def test_registered(self):
        assert "velocity_burst" in SCENARIOS.names()

    def test_burst_count_and_single_day(self, small_config):
        txns, _ = _inject("velocity_burst", small_config)
        params = small_config.scenarios["velocity_burst"].params
        lo, hi = params["burst_txns"]
        assert lo <= len(txns) <= hi
        days = {t.event_ts.date() for t in txns}
        assert len(days) == 1
        times = sorted(t.event_ts for t in txns)
        assert (times[-1] - times[0]).total_seconds() <= params["burst_hours"] * 3600

    def test_amounts_small_so_no_structuring_collision(self, small_config):
        txns, _ = _inject("velocity_burst", small_config)
        for t in txns:
            assert 0 < t.amount < 0.5 * small_config.reporting_threshold

    def test_single_target_and_label_coverage(self, small_config):
        txns, label = _inject("velocity_burst", small_config)
        dests = {t.dest_account for t in txns}
        assert len(dests) == 1
        assert set(label.account_ids) == dests
        assert set(label.txn_ids) == {t.txn_id for t in txns}


class TestDraining:
    def test_registered(self):
        assert "draining" in SCENARIOS.names()

    def test_accumulate_then_drain_ordering(self, small_config):
        txns, _ = _inject("draining", small_config)
        params = small_config.scenarios["draining"].params
        lo, hi = params["accumulation_txns"]
        accumulation, drain = txns[:-1], txns[-1]
        assert lo <= len(accumulation) <= hi
        assert all(t.txn_type == "CASH_IN" for t in accumulation)
        assert drain.txn_type == "TRANSFER"
        assert max(t.event_ts for t in accumulation) < drain.event_ts

    def test_drain_carries_a_share_rather_than_a_predicted_amount(self, small_config):
        """At injection the drain has no amount — only the share it will take.

        The balance when it lands is still being changed by background activity,
        so predicting a sum here is guessing. It used to guess too high, the
        Ledger dropped the drain as an overdraft, and the label survived to
        claim a transaction that was never written. The Ledger now resolves the
        share against the real balance (see test_ground_truth_integrity.py).
        """
        txns, label = _inject("draining", small_config)
        lo, hi = small_config.scenarios["draining"].params["drain_fraction"]
        drain = txns[-1]

        assert drain.amount is None, "the drain must not predict an amount"
        assert lo - 0.001 <= drain.amount_fraction <= hi + 0.001
        assert label.params["drain_fraction"] == pytest.approx(drain.amount_fraction)

    def test_targets_a_dormant_mule_when_available(self, small_config):
        # Mules have near-zero background spending, so the drain's 1-4% buffer
        # can't be eaten before the drain executes; a casual user's month of
        # spending can — and did, in a full-scale run — overdraw the drain.
        rngf = RngFactory(small_config.seed)
        accounts = build_population(small_config, rngf).accounts
        personas = {a.account_id: a.persona for a in accounts}
        for i in range(5):
            txns, _ = _inject("draining", small_config, scenario_index=i)
            assert personas[txns[-1].orig_account] == "dormant_mule"

    def test_drain_leaves_the_target_account(self, small_config):
        txns, label = _inject("draining", small_config)
        accumulation, drain = txns[:-1], txns[-1]
        target = accumulation[0].dest_account
        assert drain.orig_account == target
        assert drain.dest_account != target
        assert target in label.account_ids

    def test_label_covers_all_txns(self, small_config):
        txns, label = _inject("draining", small_config)
        assert label.scenario_type == "draining"
        assert set(label.txn_ids) == {t.txn_id for t in txns}
