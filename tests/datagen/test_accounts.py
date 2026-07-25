from collections import Counter

from datagen.customers import build_population
from datagen.rng import RngFactory


def test_exact_count_and_unique_ids(small_config):
    accounts = build_population(small_config, RngFactory(small_config.seed)).accounts
    assert len(accounts) == small_config.n_accounts
    assert len({a.account_id for a in accounts}) == small_config.n_accounts


def test_persona_mix_proportions(small_config):
    accounts = build_population(small_config, RngFactory(small_config.seed)).accounts
    counts = Counter(a.persona for a in accounts)
    # Largest-remainder allocation: counts must match the mix exactly at n=40.
    assert counts["salaried_worker"] == 20
    assert counts["small_merchant"] == 8
    assert counts["casual_user"] == 8
    assert counts["dormant_mule"] == 4


def test_deterministic_given_seed(small_config):
    a = build_population(small_config, RngFactory(small_config.seed)).accounts
    b = build_population(small_config, RngFactory(small_config.seed)).accounts
    assert a == b


def test_accounts_have_pii_and_balance(small_config):
    accounts = build_population(small_config, RngFactory(small_config.seed)).accounts
    for acct in accounts:
        assert acct.name
        assert acct.opening_balance >= 0
        assert acct.region
