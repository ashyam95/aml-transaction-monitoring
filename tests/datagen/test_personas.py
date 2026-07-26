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


def day_of(acct, day, world, rngf=None):
    """One account's background activity for one day, as the simulator runs it."""
    _, default_rngf, accounts = world
    rngf = rngf or default_rngf
    # The same pool the simulator builds — index-addressed, never materialised.
    others = counterparty_pools(accounts)[acct.account_id]
    persona = PERSONAS.create(acct.persona, rngf=rngf)
    rng = rngf.stream(f"background:{acct.account_id}:{day.isoformat()}")
    return persona.daily_transactions(acct, day, others, rng)


def txns_for(persona_name, day, world):
    acct = next(a for a in world[2] if a.persona == persona_name)
    return acct, day_of(acct, day, world)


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


def _salary(acct, txns):
    return next(t for t in txns if t.dest_account == acct.account_id)


class TestSalaryComesFromOutsideTheBank:
    """An employer is not one of this bank's customers.

    Payday used to be a TRANSFER *out of* a randomly chosen account, which made
    every customer somebody's occasional employer. That is wrong on its own
    terms — a stranger's account is debited to pay your wages — and it wrecked
    detection: a drained mule picked as an employer emitted a four-figure
    outbound days later, breaking the silence R4 keys on, so the real drain
    became unfindable. Money entering from outside the modelled bank is exactly
    what CASH_IN with no originating account means.
    """

    def test_payday_credit_has_no_originating_account(self, world):
        acct, txns = txns_for("salaried_worker", date(2026, 1, 1), world)
        salary = _salary(acct, txns)

        assert salary.txn_type == "CASH_IN"
        assert salary.orig_account is None
        assert salary.orig_name is None
        assert salary.amount > 0

    def test_nobody_else_is_debited_on_payday(self, world):
        acct, txns = txns_for("salaried_worker", date(2026, 1, 1), world)
        debited = {t.orig_account for t in txns if t.orig_account is not None}
        assert debited <= {acct.account_id}, "only the worker's own account may pay out"

    def test_the_same_person_is_paid_the_same_every_payday(self, world):
        """A salary is a number you have, not a fresh draw each month."""
        amounts = set()
        for month in (1, 2, 3):
            acct, txns = txns_for("salaried_worker", date(2026, month, 1), world)
            amounts.add(_salary(acct, txns).amount)
        assert len(amounts) == 1, f"salary changed month to month: {sorted(amounts)}"

    def test_different_people_earn_different_salaries(self, world):
        _, _, accounts = world
        workers = [a for a in accounts if a.persona == "salaried_worker"][:5]
        amounts = {_salary(a, day_of(a, date(2026, 1, 1), world)).amount for a in workers}
        assert len(amounts) == len(workers), "one salary for everyone is not a distribution"

    def test_salary_still_answers_to_the_master_seed(self, world):
        """Guards the obvious shortcut: hashing the account id and nothing else.

        That would give a stable salary, but the same salary in every world —
        and "change the seed, get a different world" is the generator's promise.
        """
        config, rngf, accounts = world
        acct = next(a for a in accounts if a.persona == "salaried_worker")
        day = date(2026, 1, 1)

        mine = _salary(acct, day_of(acct, day, world)).amount
        elsewhere = _salary(acct, day_of(acct, day, world, RngFactory(config.seed + 1))).amount

        assert mine != elsewhere


def test_dormant_mule_is_quiet(world):
    total = 0
    for day_num in range(1, 8):
        _, txns = txns_for("dormant_mule", date(2026, 1, day_num), world)
        total += len(txns)
    _, merchant_txns = txns_for("small_merchant", date(2026, 1, 2), world)
    assert total <= len(merchant_txns), "a week of mule activity should not exceed one merchant day"
