import pandas as pd
import pytest

from datagen.models import TXN_COLUMNS
from datagen.simulator import Simulator


@pytest.fixture(scope="module")
def result(small_config_module):
    return Simulator(small_config_module).run()


@pytest.fixture(scope="module")
def small_config_module():
    from datagen.config import config_from_dict
    from datagen.profiles import dev_profile

    return config_from_dict(dev_profile())


def test_schema_is_exactly_the_bronze_contract(result):
    assert list(result.transactions.columns) == TXN_COLUMNS


def test_no_ground_truth_leaks_into_transactions(result):
    for col in result.transactions.columns:
        assert "scenario" not in col
        assert "corrupt" not in col


def test_scenario_txns_present_and_labeled(result):
    txn_ids = set(result.transactions["txn_id"])
    assert len(result.labels) == 4
    assert {label.scenario_type for label in result.labels} == {
        "structuring",
        "layering",
        "velocity_burst",
        "draining",
    }
    # Subset check doubles as ledger-survival proof: no scenario txn may be
    # dropped for overdrawing — every scenario must be self-funding.
    for label in result.labels:
        assert set(label.txn_ids) <= txn_ids


def test_corruptions_reference_real_rows_and_respect_protection(result):
    txn_ids = set(result.transactions["txn_id"])
    protected = {tid for label in result.labels for tid in label.txn_ids}
    for record in result.corruptions:
        assert record.txn_id in txn_ids
        assert record.txn_id not in protected


def test_balances_tie_out_for_clean_transfers(result):
    df = result.transactions
    corrupted = {r.txn_id for r in result.corruptions}
    clean = df[~df["txn_id"].isin(corrupted) & df["orig_account"].notna()]
    assert not clean.empty
    diff = clean["orig_balance_before"] - clean["amount"] - clean["orig_balance_after"]
    assert diff.abs().max() < 0.01


def test_end_to_end_determinism(small_config_module):
    a = Simulator(small_config_module).run()
    b = Simulator(small_config_module).run()
    pd.testing.assert_frame_equal(a.transactions, b.transactions)
    assert a.labels == b.labels
    assert a.corruptions == b.corruptions


def test_processing_dates_cover_every_transaction(result, small_config_module):
    # One per row, not one per txn_id: a duplicate_txn replay shares its id with
    # the row it copies and may be delivered on a different day.
    assert len(result.processing_dates) == len(result.transactions)
    # Processing dates are pre-corruption event dates: always inside the sim window.
    for d in result.processing_dates:
        offset = (d - small_config_module.start_date).days
        assert 0 <= offset < small_config_module.n_days


def test_scenarios_do_not_share_accounts(result):
    # Two scenarios landing on one account contaminate each other's pattern
    # (e.g. structuring deposits inflate the balance a draining scenario
    # computed its drain against), making the ground truth self-contradictory.
    seen: dict[str, str] = {}
    for label in result.labels:
        for account in label.account_ids:
            assert account not in seen, f"{account} used by both {seen[account]} and {label.scenario_id}"
            seen[account] = label.scenario_id


def test_result_carries_customer_dimension(result):
    assert result.customers
    customer_ids = {c.customer_id for c in result.customers}
    assert {a.customer_id for a in result.accounts} <= customer_ids


def test_traffic_is_mostly_clean(result):
    flagged = {tid for label in result.labels for tid in label.txn_ids}
    assert len(flagged) / len(result.transactions) < 0.05
