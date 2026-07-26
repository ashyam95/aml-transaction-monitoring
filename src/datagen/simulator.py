"""The pipeline orchestrator: accounts -> background -> scenarios -> ledger -> corruption."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import pandas as pd

from datagen.config import DatagenConfig
from datagen.corruption import CORRUPTIONS
from datagen.counterparties import pools as counterparty_pools
from datagen.customers import build_population
from datagen.models import TXN_COLUMNS, Account, CorruptionRecord, Customer, GroundTruthLabel, Transaction
from datagen.personas import PERSONAS
from datagen.rng import RngFactory
from datagen.scenarios import SCENARIOS


@dataclass
class SimulationResult:
    transactions: pd.DataFrame
    customers: list[Customer]
    accounts: list[Account]
    labels: list[GroundTruthLabel]
    corruptions: list[CorruptionRecord]
    # txn_id -> the day the source system "processed" the row (its pre-corruption
    # event date). Batch files are keyed by this, so a future_timestamp-corrupted
    # row still arrives in its original day's extract — corrupted and detectable.
    processing_dates: dict[str, object]


class Ledger:
    """Stamps internally consistent before/after balances in timestamp order.

    Outbound transactions that would overdraw the account are dropped — an
    account cannot spend money it does not have.
    """

    def __init__(self, accounts: list[Account]):
        self._balances = {a.account_id: a.opening_balance for a in accounts}

    def stamp(self, txns: list[Transaction]) -> list[Transaction]:
        kept = []
        for txn in sorted(txns, key=lambda t: (t.event_ts, t.txn_id)):
            orig, dest = txn.orig_account, txn.dest_account
            if orig is not None:
                if self._balances[orig] < txn.amount:
                    continue
                txn.orig_balance_before = round(self._balances[orig], 2)
                self._balances[orig] -= txn.amount
                txn.orig_balance_after = round(self._balances[orig], 2)
            if dest is not None:
                txn.dest_balance_before = round(self._balances[dest], 2)
                self._balances[dest] += txn.amount
                txn.dest_balance_after = round(self._balances[dest], 2)
            kept.append(txn)
        return kept


class Simulator:
    def __init__(self, config: DatagenConfig):
        self.config = config

    def run(self) -> SimulationResult:
        config = self.config
        rngf = RngFactory(config.seed)
        population = build_population(config, rngf)
        accounts = population.accounts
        personas = {name: PERSONAS.create(name) for name in config.persona_mix}
        others = counterparty_pools(accounts)

        txns: list[Transaction] = []
        for day_offset in range(config.n_days):
            day = config.start_date + timedelta(days=day_offset)
            for account in accounts:
                rng = rngf.stream(f"background:{account.account_id}:{day.isoformat()}")
                txns.extend(
                    personas[account.persona].daily_transactions(
                        account, day, others[account.account_id], rng
                    )
                )

        labels: list[GroundTruthLabel] = []
        used_accounts: set[str] = set()
        for name, scenario_config in config.scenarios.items():
            strategy = SCENARIOS.create(name)
            for i in range(scenario_config.count):
                scenario_txns, label = strategy.inject(
                    scenario_id=f"{name}-{i}",
                    accounts=accounts,
                    config=config,
                    params=scenario_config.params,
                    rng=rngf.stream(f"scenario:{name}:{i}"),
                    exclude=used_accounts,
                )
                txns.extend(scenario_txns)
                labels.append(label)
                used_accounts.update(label.account_ids)

        txns = Ledger(accounts).stamp(txns)
        # Captured before corruption: duplicates share the txn_id, and a
        # mutated event_ts must not move a row to a different batch file.
        processing_dates = {t.txn_id: t.event_ts.date() for t in txns}

        protected = {tid for label in labels for tid in label.txn_ids} if config.protect_scenarios else set()
        corruptions: list[CorruptionRecord] = []
        for name, rate in config.corruption_rates.items():
            strategy = CORRUPTIONS.create(name)
            txns, records = strategy.apply(txns, rate, protected, rngf.stream(f"corruption:{name}"))
            corruptions.extend(records)

        df = pd.DataFrame([{col: getattr(t, col) for col in TXN_COLUMNS} for t in txns], columns=TXN_COLUMNS)
        df["event_ts"] = pd.to_datetime(df["event_ts"])
        return SimulationResult(
            transactions=df,
            customers=population.customers,
            accounts=accounts,
            labels=labels,
            corruptions=corruptions,
            processing_dates=processing_dates,
        )
