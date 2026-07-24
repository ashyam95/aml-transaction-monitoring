"""Account population — thin wrapper kept for API stability; see customers.py."""

from __future__ import annotations

from datagen.config import DatagenConfig
from datagen.customers import build_population
from datagen.models import Account
from datagen.rng import RngFactory


def build_accounts(config: DatagenConfig, rng_factory: RngFactory) -> list[Account]:
    return build_population(config, rng_factory).accounts
