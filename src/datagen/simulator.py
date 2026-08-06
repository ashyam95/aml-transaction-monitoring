"""The pipeline orchestrator: accounts -> background -> scenarios -> ledger -> corruption."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import numpy as np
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
    # One delivery date per *row* of `transactions`, positionally aligned: the
    # day the source system "processed" it. Batch files are keyed by this, so a
    # future_timestamp-corrupted row still arrives in its original day's extract
    # — corrupted and detectable.
    #
    # Per row rather than per txn_id, because a `duplicate_txn` replay shares
    # its id with the row it copies and can still arrive on a different day. An
    # id-keyed map could not represent that, and its inability was silently
    # deciding a design question downstream (see `delivery_schedule`).
    processing_dates: list[object]


class LabelIntegrityError(RuntimeError):
    """The answer key references a transaction that is not in the data."""


def verify_labels(txns: list[Transaction], labels: list[GroundTruthLabel]) -> None:
    """Every labelled transaction must exist, or the answer key is a lie.

    The Ledger drops overdrawing transactions, and labels are written before it
    runs. Without this check a dropped scenario transaction leaves ground truth
    asserting an event that never happened, and evaluation scores the detector
    as missing something it could not see. Failing loudly here is the whole
    point: a quietly wrong answer key invalidates every measurement built on it.
    """
    generated = {txn.txn_id for txn in txns}
    for label in labels:
        missing = [txn_id for txn_id in label.txn_ids if txn_id not in generated]
        if missing:
            raise LabelIntegrityError(
                f"{label.scenario_id} ({label.scenario_type}) references transactions absent "
                f"from the generated data: {missing}. A scenario transaction was dropped — "
                "most likely an overdraft — so the answer key would claim an event that "
                "never occurred."
            )


def delivery_dates(txns: list[Transaction], config: DatagenConfig, rng) -> dict[str, object]:
    """When the bank *saw* each transaction, which is not when it happened.

    Until this existed the two were identical — every row landed in the batch
    for its own event date, so the lag was zero for every row in the dataset.
    That is not what a feed looks like, and it makes event-time handling
    impossible to evaluate: a watermark that never waits proves nothing.

    Only the delivery date moves. `event_ts` is the fact and is never touched,
    so nothing downstream that reasons about *when something happened* can
    tell the difference — which is the property that makes a streaming
    reader's disagreement with the batch one meaningful rather than noise.

    Delays are heavy-tailed (each extra day half as likely as the one before),
    because real lateness is: a retry, a slow partner file, an app that was
    offline over a weekend. A uniform draw would put p99 at the maximum and
    turn choosing a watermark into a non-question.

    A row delayed past the end of the simulation is clamped to the last day
    rather than dropped. Dropping would silently delete rows the ground-truth
    labels reference, which is the failure `verify_labels` exists to catch.
    """
    on_time = {t.txn_id: t.event_ts.date() for t in txns}
    if config.late_arrival_rate <= 0 or not txns:
        return on_time

    max_delay = max(1, config.late_arrival_max_delay_days)
    last_day = config.start_date + timedelta(days=config.n_days - 1)
    # Halving weights: 1 day late is the common case, the tail thins fast.
    weights = np.array([0.5**index for index in range(max_delay)])
    weights /= weights.sum()

    ids = list(on_time)
    delayed = rng.random(len(ids)) < config.late_arrival_rate
    drawn = rng.choice(np.arange(1, max_delay + 1), size=len(ids), p=weights)

    for txn_id, is_late, days in zip(ids, delayed, drawn, strict=True):
        if not is_late:
            continue
        # min(), not a drop: a straggler still has to appear somewhere.
        on_time[txn_id] = min(on_time[txn_id] + timedelta(days=int(days)), last_day)
    return on_time


def delivery_schedule(
    txns: list[Transaction], base: dict[str, object], config: DatagenConfig
) -> list[object]:
    """Spread each row's delivery date, so a replay can miss its original's file.

    `delivery_dates` answers "when did this transaction arrive" for a set of
    distinct transactions. This answers it for the *rows* that actually get
    written, which is not the same question once `duplicate_txn` has appended a
    copy carrying the same `txn_id`.

    Before this existed, both copies looked up one id-keyed date and therefore
    always landed in the same batch file. That is a legitimate shape — a single
    extract emitting a row twice — but it was the *only* shape available, and it
    made two very different dedup strategies score identically: a window over the
    whole table and a window over one micro-batch both catch a replay that
    shares a file with its original. The thing that separates them is a replay
    that does not, and the generator could not produce one.

    The nth sighting of an id is delivered n * `duplicate_replay_delay_days`
    after the first, clamped to the last simulated day. A fixed step rather than
    a distribution: what matters is whether the copies cross a file boundary,
    not how far apart they end up.
    """
    delay = timedelta(days=config.duplicate_replay_delay_days)
    last_day = config.start_date + timedelta(days=config.n_days - 1)
    seen: dict[str, int] = {}
    schedule = []
    for txn in txns:
        repeat = seen.get(txn.txn_id, 0)
        seen[txn.txn_id] = repeat + 1
        # min(), not a drop: a replay still has to appear somewhere.
        schedule.append(min(base[txn.txn_id] + repeat * delay, last_day))
    return schedule


class Ledger:
    """Stamps internally consistent before/after balances in timestamp order.

    Outbound transactions that would overdraw the account are dropped — an
    account cannot spend money it does not have. Transactions carrying an
    `amount_fraction` are sized here instead: they take that share of the
    balance actually on hand, so they can never overdraw.
    """

    def __init__(self, accounts: list[Account]):
        self._balances = {a.account_id: a.opening_balance for a in accounts}

    def stamp(self, txns: list[Transaction]) -> list[Transaction]:
        kept = []
        for txn in sorted(txns, key=lambda t: (t.event_ts, t.txn_id)):
            orig, dest = txn.orig_account, txn.dest_account
            if txn.amount_fraction is not None and orig is not None:
                # Resolved before the overdraft check, which it therefore passes.
                txn.amount = round(txn.amount_fraction * self._balances[orig], 2)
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
        personas = {name: PERSONAS.create(name, rngf=rngf) for name in config.persona_mix}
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
        verify_labels(txns, labels)
        # Captured before corruption: a mutated event_ts must not move a row to
        # a different batch file. Replays are dated afterwards, once they exist.
        arrival = delivery_dates(txns, config, rngf.stream("late_arrival"))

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
            processing_dates=delivery_schedule(txns, arrival, config),
        )
