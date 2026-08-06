"""Load and validate the datagen YAML config into typed objects."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import yaml


class ConfigError(ValueError):
    pass


@dataclass
class ScenarioConfig:
    count: int
    params: dict = field(default_factory=dict)


@dataclass
class DatagenConfig:
    seed: int
    start_date: date
    n_days: int
    n_accounts: int
    reporting_threshold: float
    persona_mix: dict[str, float]
    scenarios: dict[str, ScenarioConfig]
    corruption_rates: dict[str, float]
    protect_scenarios: bool
    output_dir: str
    batch_format: str = "csv"
    # Share of rows delivered after the day they happened, and how far
    # behind at most. 0.0 keeps arrival == event, which is what every
    # existing fingerprint was recorded against.
    late_arrival_rate: float = 0.0
    late_arrival_max_delay_days: int = 3
    # How many days after the original a `duplicate_txn` replay is delivered.
    # 0 puts both copies in the same file, which is what every existing
    # fingerprint was recorded against — and which makes a micro-batch-scoped
    # dedup indistinguishable from a table-scoped one.
    duplicate_replay_delay_days: int = 0
    accounts_per_customer: dict[int, float] = field(default_factory=lambda: {1: 1.0})


def load_config(path: str | Path) -> DatagenConfig:
    with open(path) as f:
        return config_from_dict(yaml.safe_load(f))


def config_from_dict(raw: dict) -> DatagenConfig:
    sim = raw["simulation"]
    start = sim["start_date"]
    if isinstance(start, str):
        start = date.fromisoformat(start)

    n_accounts = int(sim["n_accounts"])
    n_days = int(sim["n_days"])
    if n_accounts <= 0:
        raise ConfigError("n_accounts must be positive")
    if n_days <= 0:
        raise ConfigError("n_days must be positive")

    mix = {k: float(v) for k, v in raw["persona_mix"].items()}
    if abs(sum(mix.values()) - 1.0) > 1e-6:
        raise ConfigError(f"persona_mix must sum to 1.0, got {sum(mix.values()):.4f}")

    scenarios = {}
    for name, spec in (raw.get("scenarios") or {}).items():
        spec = dict(spec)
        count = int(spec.pop("count", 0))
        if count < 0:
            raise ConfigError(f"scenario {name}: count must be >= 0")
        scenarios[name] = ScenarioConfig(count=count, params=spec)

    corruption = raw.get("corruption") or {}
    rates = {k: float(v) for k, v in (corruption.get("rates") or {}).items()}
    for name, rate in rates.items():
        if not 0.0 <= rate <= 1.0:
            raise ConfigError(f"corruption rate {name} must be in [0, 1], got {rate}")

    replay_delay = int(corruption.get("duplicate_replay_delay_days", 0))
    if replay_delay < 0:
        raise ConfigError(f"duplicate_replay_delay_days must be >= 0, got {replay_delay}")

    customers = raw.get("customers") or {}
    apc = {int(k): float(v) for k, v in (customers.get("accounts_per_customer") or {1: 1.0}).items()}
    if any(k < 1 for k in apc) or abs(sum(apc.values()) - 1.0) > 1e-6:
        raise ConfigError(f"accounts_per_customer must have keys >= 1 and sum to 1.0, got {apc}")

    return DatagenConfig(
        seed=int(raw["seed"]),
        start_date=start,
        n_days=n_days,
        n_accounts=n_accounts,
        reporting_threshold=float(raw["reporting_threshold"]),
        persona_mix=mix,
        scenarios=scenarios,
        corruption_rates=rates,
        protect_scenarios=bool(corruption.get("protect_scenarios", True)),
        duplicate_replay_delay_days=replay_delay,
        output_dir=str((raw.get("output") or {}).get("dir", "data/raw")),
        batch_format=str((raw.get("output") or {}).get("batch_format", "csv")),
        late_arrival_rate=float((raw.get("late_arrival") or {}).get("rate", 0.0)),
        late_arrival_max_delay_days=int((raw.get("late_arrival") or {}).get("max_delay_days", 3)),
        accounts_per_customer=apc,
    )
