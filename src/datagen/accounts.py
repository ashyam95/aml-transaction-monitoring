"""Build the account population from the configured persona mix."""
from __future__ import annotations

from datetime import timedelta

from datagen.config import DatagenConfig
from datagen.models import Account
from datagen.personas import PERSONAS, _pick
from datagen.rng import RngFactory

FIRST_NAMES = [
    "Amina", "Kwame", "Fatou", "Jabari", "Zainab", "Kofi", "Ngozi", "Sekou",
    "Mariam", "Tunde", "Adaeze", "Moussa", "Halima", "Chidi", "Aissatou", "Femi",
]
LAST_NAMES = [
    "Diallo", "Okafor", "Mensah", "Traore", "Abubakar", "Kamara", "Osei", "Ndiaye",
    "Adeyemi", "Toure", "Boateng", "Sow", "Eze", "Keita", "Owusu", "Cisse",
]
REGIONS = ["north", "south", "east", "west", "central"]


def _allocate(n: int, mix: dict[str, float]) -> dict[str, int]:
    """Largest-remainder allocation so counts hit n exactly."""
    exact = {name: n * share for name, share in mix.items()}
    counts = {name: int(v) for name, v in exact.items()}
    leftover = n - sum(counts.values())
    by_remainder = sorted(mix, key=lambda k: exact[k] - counts[k], reverse=True)
    for name in by_remainder[:leftover]:
        counts[name] += 1
    return counts


def build_accounts(config: DatagenConfig, rng_factory: RngFactory) -> list[Account]:
    rng = rng_factory.stream("accounts")
    counts = _allocate(config.n_accounts, config.persona_mix)
    accounts = []
    i = 0
    for persona_name, count in counts.items():
        persona = PERSONAS.create(persona_name)
        for _ in range(count):
            accounts.append(
                Account(
                    account_id=f"ACC{i:06d}",
                    name=f"{_pick(rng, FIRST_NAMES)} {_pick(rng, LAST_NAMES)}",
                    persona=persona_name,
                    opened_on=config.start_date - timedelta(days=int(rng.integers(30, 3 * 365))),
                    region=_pick(rng, REGIONS),
                    opening_balance=persona.opening_balance(rng),
                )
            )
            i += 1
    return accounts
