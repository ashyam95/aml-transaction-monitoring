from datetime import timedelta

import pytest

from datagen.accounts import build_accounts
from datagen.rng import RngFactory
from datagen.scenarios import SCENARIOS


@pytest.fixture
def injection(small_config):
    rngf = RngFactory(small_config.seed)
    accounts = build_accounts(small_config, rngf)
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
