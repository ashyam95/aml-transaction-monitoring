"""Scenario strategies: scripted AML typologies injected over background traffic."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from typing import ClassVar

import numpy as np

from datagen.config import DatagenConfig
from datagen.models import Account, GroundTruthLabel, Transaction
from datagen.personas import _pick, _txn_id
from datagen.registry import Registry

SCENARIOS = Registry("scenario")


def _quiet_pool(accounts: list[Account]) -> list[Account]:
    """Mules first, then casual users — accounts whose background noise is lowest."""
    mules = [a for a in accounts if a.persona == "dormant_mule"]
    casual = [a for a in accounts if a.persona == "casual_user"]
    return (mules + casual) or accounts


def _sample_distinct(rng: np.random.Generator, pool: list[Account], n: int) -> list[Account]:
    idx = rng.choice(len(pool), size=min(n, len(pool)), replace=False)
    return [pool[int(i)] for i in idx]


def _available(pool: list[Account], exclude: set[str] | None) -> list[Account]:
    """Prefer accounts no other scenario has touched — two scenarios sharing an
    account contaminate each other's pattern. Falls back to the full pool only
    when every candidate is taken (tiny worlds)."""
    if not exclude:
        return pool
    free = [a for a in pool if a.account_id not in exclude]
    return free or pool


def _window_start(config: DatagenConfig, rng: np.random.Generator, day_fraction: float = 1.0) -> datetime:
    day_offset = int(rng.integers(0, max(1, int(config.n_days * day_fraction))))
    start_day = config.start_date + timedelta(days=day_offset)
    return datetime(start_day.year, start_day.month, start_day.day) + timedelta(
        hours=int(rng.integers(8, 18))
    )


class ScenarioStrategy(ABC):
    name: ClassVar[str]

    @abstractmethod
    def inject(
        self,
        scenario_id: str,
        accounts: list[Account],
        config: DatagenConfig,
        params: dict,
        rng: np.random.Generator,
        exclude: set[str] | None = None,
    ) -> tuple[list[Transaction], GroundTruthLabel]: ...


@SCENARIOS.register
class StructuringScenario(ScenarioStrategy):
    """k cash deposits, each just under the reporting threshold, inside one window."""

    name = "structuring"

    def inject(self, scenario_id, accounts, config, params, rng, exclude=None):
        mules = [a for a in accounts if a.persona == "dormant_mule"]
        target = _pick(rng, _available(mules or accounts, exclude))

        k = int(rng.integers(params["min_txns"], params["max_txns"] + 1))
        lo, hi = params["amount_band"]
        window_hours = params["window_hours"]

        day_offset = int(rng.integers(0, max(1, config.n_days - 1)))
        start_day = config.start_date + timedelta(days=day_offset)
        window_start = datetime(start_day.year, start_day.month, start_day.day) + timedelta(
            hours=int(rng.integers(8, 18))
        )
        offsets = np.sort(rng.uniform(0, window_hours * 3600 * 0.9, size=k))

        txns = [
            Transaction(
                txn_id=_txn_id(rng),
                event_ts=window_start + timedelta(seconds=float(off)),
                txn_type="CASH_IN",
                amount=round(float(rng.uniform(lo, hi)) * config.reporting_threshold, 2),
                orig_account=None,
                dest_account=target.account_id,
                orig_name=None,
                dest_name=target.name,
                channel=_pick(rng, ["atm", "branch"]),
            )
            for off in offsets
        ]

        label = GroundTruthLabel(
            scenario_id=scenario_id,
            scenario_type=self.name,
            account_ids=[target.account_id],
            txn_ids=[t.txn_id for t in txns],
            params={
                "k": k,
                "window_start": window_start.isoformat(),
                "window_hours": window_hours,
                "amount_band": [lo, hi],
            },
        )
        return txns, label


@SCENARIOS.register
class LayeringScenario(ScenarioStrategy):
    """Placement deposit, then a chain of fast forwards, then cash-out.

    Every hop forwards a band fraction of what it received, so the chain is
    self-funding and can never be dropped by the Ledger's overdraft rule.
    """

    name = "layering"

    def inject(self, scenario_id, accounts, config, params, rng, exclude=None):
        depth = int(rng.integers(params["min_depth"], params["max_depth"] + 1))
        chain = _sample_distinct(rng, _available(_quiet_pool(accounts), exclude), depth + 1)
        depth = len(chain) - 1  # pool may be smaller than requested
        lo, hi = params["forward_fraction"]
        p_lo, p_hi = params["placement_band"]
        max_delay = params["max_hop_delay_minutes"]

        ts = _window_start(config, rng)
        amount = round(float(rng.uniform(p_lo, p_hi)) * config.reporting_threshold, 2)
        txns = [
            Transaction(
                txn_id=_txn_id(rng),
                event_ts=ts,
                txn_type="CASH_IN",
                amount=amount,
                orig_account=None,
                dest_account=chain[0].account_id,
                orig_name=None,
                dest_name=chain[0].name,
                channel=_pick(rng, ["atm", "branch"]),
            )
        ]
        for i in range(depth):
            ts += timedelta(minutes=float(rng.uniform(1, max_delay)))
            amount = round(amount * float(rng.uniform(lo, hi)), 2)
            txns.append(
                Transaction(
                    txn_id=_txn_id(rng),
                    event_ts=ts,
                    txn_type="TRANSFER",
                    amount=amount,
                    orig_account=chain[i].account_id,
                    dest_account=chain[i + 1].account_id,
                    orig_name=chain[i].name,
                    dest_name=chain[i + 1].name,
                    channel=_pick(rng, ["web", "mobile"]),
                )
            )
        ts += timedelta(minutes=float(rng.uniform(1, max_delay)))
        txns.append(
            Transaction(
                txn_id=_txn_id(rng),
                event_ts=ts,
                txn_type="CASH_OUT",
                amount=round(amount * float(rng.uniform(lo, hi)), 2),
                orig_account=chain[-1].account_id,
                dest_account=None,
                orig_name=chain[-1].name,
                dest_name=None,
                channel="atm",
            )
        )

        label = GroundTruthLabel(
            scenario_id=scenario_id,
            scenario_type=self.name,
            account_ids=[a.account_id for a in chain],
            txn_ids=[t.txn_id for t in txns],
            params={
                "depth": depth,
                "placement_amount": txns[0].amount,
                "forward_fraction": [lo, hi],
                "start": txns[0].event_ts.isoformat(),
            },
        )
        return txns, label


@SCENARIOS.register
class VelocityBurstScenario(ScenarioStrategy):
    """A quiet account suddenly receives a flood of small deposits in one day.

    Amounts stay far below the reporting threshold so the burst never
    resembles structuring — velocity is about count, not amount.
    """

    name = "velocity_burst"

    def inject(self, scenario_id, accounts, config, params, rng, exclude=None):
        # Casual users only: the scenario's premise is a QUIET account suddenly
        # flooding. A salaried worker's baseline (daily debits + payday) is
        # noisy enough that a 5x-baseline rule legitimately may not fire —
        # which would make the ground truth claim something detection can't
        # honestly deliver.
        quiet = [a for a in accounts if a.persona == "casual_user"] or accounts
        target = _pick(rng, _available(quiet, exclude))
        b_lo, b_hi = params["burst_txns"]
        n = int(rng.integers(b_lo, b_hi + 1))
        burst_hours = int(params["burst_hours"])

        # Burst in the later half of the simulation so a baseline exists.
        day_offset = int(rng.integers(config.n_days // 2, config.n_days))
        burst_day = config.start_date + timedelta(days=day_offset)
        base_hour = int(rng.integers(0, max(1, 24 - burst_hours)))
        base = datetime(burst_day.year, burst_day.month, burst_day.day) + timedelta(hours=base_hour)
        offsets = np.sort(rng.uniform(0, burst_hours * 3600, size=n))

        txns = [
            Transaction(
                txn_id=_txn_id(rng),
                event_ts=base + timedelta(seconds=float(off)),
                txn_type="CASH_IN",
                amount=round(float(rng.lognormal(params["amount_mean"], params["amount_sigma"])), 2),
                orig_account=None,
                dest_account=target.account_id,
                orig_name=None,
                dest_name=target.name,
                channel=_pick(rng, ["mobile", "atm"]),
            )
            for off in offsets
        ]

        label = GroundTruthLabel(
            scenario_id=scenario_id,
            scenario_type=self.name,
            account_ids=[target.account_id],
            txn_ids=[t.txn_id for t in txns],
            params={"n_txns": n, "burst_day": burst_day.isoformat(), "burst_hours": burst_hours},
        )
        return txns, label


@SCENARIOS.register
class DrainingScenario(ScenarioStrategy):
    """Weeks of deposits, then one transfer emptying the account, then silence.

    The drain carries a *share*, not an amount: the Ledger resolves it against
    whatever the account actually holds when the transfer lands. Predicting
    that balance here is impossible — background traffic keeps changing it —
    and getting it wrong meant the Ledger dropped the drain as an overdraft
    while its label survived, so the answer key claimed a transaction that was
    never written.
    """

    name = "draining"

    def inject(self, scenario_id, accounts, config, params, rng, exclude=None):
        # Mules only when available: their near-zero background spending can't
        # eat the drain's small buffer the way a casual user's month of
        # spending can (which would overdraw — and drop — the drain transfer).
        mules = [a for a in accounts if a.persona == "dormant_mule"]
        target = _pick(
            rng, _available(mules, exclude) if mules else _available(_quiet_pool(accounts), exclude)
        )
        a_lo, a_hi = params["accumulation_txns"]
        k = int(rng.integers(a_lo, a_hi + 1))
        amt_lo, amt_hi = params["accumulation_amount_band"]

        acc_window_days = max(1, int(config.n_days * 0.6))
        txns = sorted(
            (
                Transaction(
                    txn_id=_txn_id(rng),
                    event_ts=_window_start(config, rng, day_fraction=0.6)
                    + timedelta(seconds=int(rng.integers(0, 3600))),
                    txn_type="CASH_IN",
                    amount=round(float(rng.uniform(amt_lo, amt_hi)) * config.reporting_threshold, 2),
                    orig_account=None,
                    dest_account=target.account_id,
                    orig_name=None,
                    dest_name=target.name,
                    channel=_pick(rng, ["atm", "branch"]),
                )
                for _ in range(k)
            ),
            key=lambda t: t.event_ts,
        )

        drain_day_offset = min(config.n_days - 1, acc_window_days + int(rng.integers(0, 3)))
        drain_day = config.start_date + timedelta(days=drain_day_offset)
        drain_ts = datetime(drain_day.year, drain_day.month, drain_day.day) + timedelta(
            hours=int(rng.integers(8, 18))
        )
        if drain_ts <= txns[-1].event_ts:
            drain_ts = txns[-1].event_ts + timedelta(hours=1)

        f_lo, f_hi = params["drain_fraction"]
        fraction = float(rng.uniform(f_lo, f_hi))
        available = target.opening_balance + sum(t.amount for t in txns)
        dest = _pick(rng, [a for a in accounts if a.account_id != target.account_id])
        # The amount is left to the Ledger: a drain takes this share of whatever
        # the account actually holds at that moment. Computing it here would mean
        # predicting a balance that background activity has not finished changing
        # — and when the prediction was too high the Ledger dropped the drain as
        # an overdraft while the label survived, so ground truth claimed a
        # transaction that was never written.
        drain = Transaction(
            txn_id=_txn_id(rng),
            event_ts=drain_ts,
            txn_type="TRANSFER",
            amount=None,
            amount_fraction=fraction,
            orig_account=target.account_id,
            dest_account=dest.account_id,
            orig_name=target.name,
            dest_name=dest.name,
            channel=_pick(rng, ["web", "mobile"]),
        )
        txns.append(drain)

        label = GroundTruthLabel(
            scenario_id=scenario_id,
            scenario_type=self.name,
            account_ids=[target.account_id, dest.account_id],
            txn_ids=[t.txn_id for t in txns],
            params={
                "opening_balance": target.opening_balance,
                "accumulated": round(available - target.opening_balance, 2),
                # The share taken; the realised amount depends on the balance at
                # drain time and is read from the data, not predicted here.
                "drain_fraction": fraction,
                "drain_day": drain_day.isoformat(),
            },
        )
        return txns, label
