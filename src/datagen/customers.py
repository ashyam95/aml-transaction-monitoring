"""Build the customer dimension and its accounts.

Faker is confined to this module and seeded from the master seed via a
dedicated stream, so PII generation cannot disturb any other component's
draws. Date fields (DOB, KYC date) are computed from numpy streams instead of
Faker's date helpers — those are relative to "today" and would break
same-seed reproducibility across run dates.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import numpy as np
from faker import Faker

from datagen.config import DatagenConfig
from datagen.models import Account, Customer
from datagen.personas import PERSONAS, _pick
from datagen.rng import RngFactory

REGIONS = ["north", "south", "east", "west", "central"]
RISK_RATINGS = ["low", "medium", "high"]
RISK_WEIGHTS = [0.85, 0.12, 0.03]


@dataclass
class Population:
    customers: list[Customer]
    accounts: list[Account]


def _allocate(n: int, mix: dict[str, float]) -> dict[str, int]:
    """Largest-remainder allocation so counts hit n exactly."""
    exact = {name: n * share for name, share in mix.items()}
    counts = {name: int(v) for name, v in exact.items()}
    leftover = n - sum(counts.values())
    by_remainder = sorted(mix, key=lambda k: exact[k] - counts[k], reverse=True)
    for name in by_remainder[:leftover]:
        counts[name] += 1
    return counts


def _persona_sequence(config: DatagenConfig) -> list[str]:
    counts = _allocate(config.n_accounts, config.persona_mix)
    return [name for name, count in counts.items() for _ in range(count)]


def _make_customer(index: int, config: DatagenConfig, fake: Faker, rng: np.random.Generator) -> Customer:
    age_days = int(rng.integers(18 * 365, 85 * 365))
    return Customer(
        customer_id=f"CUST{index:06d}",
        name=fake.name(),
        date_of_birth=config.start_date - timedelta(days=age_days),
        address=fake.address().replace("\n", ", "),
        national_id=fake.ssn(),
        phone=fake.phone_number(),
        email=fake.email(),
        occupation=fake.job(),
        risk_rating=RISK_RATINGS[int(rng.choice(len(RISK_RATINGS), p=RISK_WEIGHTS))],
        kyc_verified_on=config.start_date - timedelta(days=int(rng.integers(30, 3 * 365))),
    )


def build_population(config: DatagenConfig, rng_factory: RngFactory) -> Population:
    rng = rng_factory.stream("customers")
    fake = Faker()
    fake.seed_instance(int(rng_factory.stream("faker").integers(0, 2**31)))

    personas_left = _persona_sequence(config)
    sizes = sorted(config.accounts_per_customer)
    weights = [config.accounts_per_customer[k] for k in sizes]

    customers: list[Customer] = []
    accounts: list[Account] = []
    while personas_left:
        k = min(int(sizes[int(rng.choice(len(sizes), p=weights))]), len(personas_left))
        customer = _make_customer(len(customers), config, fake, rng)
        customers.append(customer)
        for _ in range(k):
            persona_name = personas_left.pop(0)
            persona = PERSONAS.create(persona_name, rngf=rng_factory)
            accounts.append(
                Account(
                    account_id=f"ACC{len(accounts):06d}",
                    customer_id=customer.customer_id,
                    account_number=fake.iban(),
                    name=customer.name,
                    persona=persona_name,
                    opened_on=config.start_date - timedelta(days=int(rng.integers(30, 3 * 365))),
                    region=_pick(rng, REGIONS),
                    opening_balance=persona.opening_balance(rng),
                )
            )
    return Population(customers=customers, accounts=accounts)
