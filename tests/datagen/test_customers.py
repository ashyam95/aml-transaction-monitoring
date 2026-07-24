from collections import Counter

import pytest

from datagen.config import ConfigError, config_from_dict
from datagen.customers import build_population
from datagen.rng import RngFactory

from conftest import small_config_dict


@pytest.fixture
def population(small_config):
    return build_population(small_config, RngFactory(small_config.seed))


def test_every_account_belongs_to_an_existing_customer(population):
    customer_ids = {c.customer_id for c in population.customers}
    for account in population.accounts:
        assert account.customer_id in customer_ids


def test_every_customer_owns_between_one_and_three_accounts(population):
    counts = Counter(a.customer_id for a in population.accounts)
    assert set(counts) == {c.customer_id for c in population.customers}
    for n in counts.values():
        assert 1 <= n <= 3


def test_multi_account_customers_exist(population):
    counts = Counter(a.customer_id for a in population.accounts)
    assert any(n >= 2 for n in counts.values()), "with 30% mass at >=2 accounts, expected at least one"


def test_account_holder_name_matches_customer(population):
    by_id = {c.customer_id: c for c in population.customers}
    for account in population.accounts:
        assert account.name == by_id[account.customer_id].name


def test_account_numbers_are_unique_pii(population):
    numbers = [a.account_number for a in population.accounts]
    assert len(set(numbers)) == len(numbers)
    for n in numbers:
        assert n and n != ""


def test_customer_pii_fields_populated(small_config, population):
    for c in population.customers:
        for field_name in ("name", "address", "national_id", "phone", "email", "occupation"):
            assert getattr(c, field_name), f"{field_name} empty on {c.customer_id}"
        assert c.risk_rating in {"low", "medium", "high"}
        assert (small_config.start_date - c.date_of_birth).days >= 18 * 365
        assert c.kyc_verified_on < small_config.start_date


def test_population_is_deterministic(small_config):
    a = build_population(small_config, RngFactory(small_config.seed))
    b = build_population(small_config, RngFactory(small_config.seed))
    assert a.customers == b.customers
    assert a.accounts == b.accounts


def test_missing_customers_section_defaults_to_one_account_each():
    d = small_config_dict()
    del d["customers"]
    config = config_from_dict(d)
    pop = build_population(config, RngFactory(config.seed))
    counts = Counter(a.customer_id for a in pop.accounts)
    assert all(n == 1 for n in counts.values())
    assert len(pop.customers) == config.n_accounts


def test_config_rejects_distribution_not_summing_to_one():
    d = small_config_dict()
    d["customers"]["accounts_per_customer"] = {1: 0.5, 2: 0.2}
    with pytest.raises(ConfigError, match="accounts_per_customer"):
        config_from_dict(d)
