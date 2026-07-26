from datetime import date

import pytest

from datagen.counterparties import pools as counterparty_pools
from datagen.customers import build_population
from datagen.personas import PERSONAS
from datagen.rng import RngFactory

EXPECTED_PERSONAS = {"salaried_worker", "small_merchant", "casual_user", "dormant_mule"}


def test_all_personas_registered():
    assert EXPECTED_PERSONAS <= set(PERSONAS.names())


@pytest.fixture
def world(small_config):
    rngf = RngFactory(small_config.seed)
    accounts = build_population(small_config, rngf).accounts
    return small_config, rngf, accounts


def txns_for(persona_name, day, world):
    config, rngf, accounts = world
    acct = next(a for a in accounts if a.persona == persona_name)
    # The same pool the simulator builds — index-addressed, never materialised.
    others = counterparty_pools(accounts)[acct.account_id]
    persona = PERSONAS.create(persona_name)
    rng = rngf.stream(f"background:{acct.account_id}:{day.isoformat()}")
    return acct, persona.daily_transactions(acct, day, others, rng)


def test_salaried_worker_gets_salary_on_payday(world):
    acct, txns = txns_for("salaried_worker", date(2026, 1, 1), world)
    credits = [t for t in txns if t.dest_account == acct.account_id]
    assert credits, "expected an inbound salary credit on payday"


def test_amounts_positive_and_timestamps_on_day(world):
    for name in EXPECTED_PERSONAS:
        for day in (date(2026, 1, 1), date(2026, 1, 3)):
            _, txns = txns_for(name, day, world)
            for t in txns:
                assert t.amount > 0
                assert t.event_ts.date() == day


def test_persona_output_is_deterministic(world):
    _, first = txns_for("small_merchant", date(2026, 1, 2), world)
    _, second = txns_for("small_merchant", date(2026, 1, 2), world)
    assert first == second


def test_dormant_mule_is_quiet(world):
    total = 0
    for day_num in range(1, 8):
        _, txns = txns_for("dormant_mule", date(2026, 1, day_num), world)
        total += len(txns)
    _, merchant_txns = txns_for("small_merchant", date(2026, 1, 2), world)
    assert total <= len(merchant_txns), "a week of mule activity should not exceed one merchant day"
