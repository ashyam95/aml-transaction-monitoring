"""Persona strategies: how each kind of account behaves day to day."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date, datetime, timedelta
from typing import ClassVar

import numpy as np

from datagen.counterparties import Counterparties
from datagen.models import Account, Transaction
from datagen.registry import Registry

PERSONAS = Registry("persona")


def _txn_id(rng: np.random.Generator) -> str:
    return f"TXN-{int(rng.integers(0, 2**63)):016x}"


def _ts(day: date, rng: np.random.Generator, start_hour: int = 7, end_hour: int = 22) -> datetime:
    seconds = int(rng.integers(start_hour * 3600, end_hour * 3600))
    return datetime(day.year, day.month, day.day) + timedelta(seconds=seconds)


def _pick(rng: np.random.Generator, seq):
    return seq[int(rng.integers(0, len(seq)))]


def _amount(rng: np.random.Generator, mean: float, sigma: float) -> float:
    return round(float(rng.lognormal(mean, sigma)), 2)


class PersonaStrategy(ABC):
    name: ClassVar[str]

    @abstractmethod
    def opening_balance(self, rng: np.random.Generator) -> float: ...

    @abstractmethod
    def daily_transactions(
        self,
        account: Account,
        day: date,
        counterparties: Counterparties,
        rng: np.random.Generator,
    ) -> list[Transaction]: ...

    def _outbound(self, account, cp, day, rng, txn_type, mean, sigma) -> Transaction:
        cash = txn_type == "CASH_OUT"
        return Transaction(
            txn_id=_txn_id(rng),
            event_ts=_ts(day, rng),
            txn_type=txn_type,
            amount=_amount(rng, mean, sigma),
            orig_account=account.account_id,
            dest_account=None if cash else cp.account_id,
            orig_name=account.name,
            dest_name=None if cash else cp.name,
            channel=_pick(rng, ["mobile", "atm", "web", "branch"]),
        )


@PERSONAS.register
class SalariedWorker(PersonaStrategy):
    name = "salaried_worker"

    def opening_balance(self, rng):
        return round(float(rng.uniform(500, 5000)), 2)

    def daily_transactions(self, account, day, counterparties, rng):
        txns = []
        if day.day == 1:  # payday: one large inbound salary credit
            employer = counterparties.pick(rng)
            txns.append(
                Transaction(
                    txn_id=_txn_id(rng),
                    event_ts=_ts(day, rng, 8, 11),
                    txn_type="TRANSFER",
                    amount=_amount(rng, 8.1, 0.25),
                    orig_account=employer.account_id,
                    dest_account=account.account_id,
                    orig_name=employer.name,
                    dest_name=account.name,
                    channel="web",
                )
            )
        for _ in range(int(rng.poisson(2.2))):
            txn_type = _pick(rng, ["PAYMENT", "PAYMENT", "DEBIT", "CASH_OUT"])
            txns.append(self._outbound(account, counterparties.pick(rng), day, rng, txn_type, 3.4, 0.7))
        return txns


@PERSONAS.register
class SmallMerchant(PersonaStrategy):
    name = "small_merchant"

    def opening_balance(self, rng):
        return round(float(rng.uniform(1000, 20000)), 2)

    def daily_transactions(self, account, day, counterparties, rng):
        txns = []
        for _ in range(int(rng.poisson(15))):  # the skewed inbound keys
            customer = counterparties.pick(rng)
            txns.append(
                Transaction(
                    txn_id=_txn_id(rng),
                    event_ts=_ts(day, rng),
                    txn_type="PAYMENT",
                    amount=_amount(rng, 3.7, 0.8),
                    orig_account=customer.account_id,
                    dest_account=account.account_id,
                    orig_name=customer.name,
                    dest_name=account.name,
                    channel=_pick(rng, ["mobile", "mobile", "web"]),
                )
            )
        if rng.random() < 0.25:  # periodic supplier payout
            txns.append(self._outbound(account, counterparties.pick(rng), day, rng, "TRANSFER", 6.5, 0.5))
        return txns


@PERSONAS.register
class CasualUser(PersonaStrategy):
    name = "casual_user"

    def opening_balance(self, rng):
        return round(float(rng.uniform(50, 1500)), 2)

    def daily_transactions(self, account, day, counterparties, rng):
        txns = []
        for _ in range(int(rng.poisson(0.7))):
            txn_type = _pick(rng, ["PAYMENT", "CASH_OUT"])
            txns.append(self._outbound(account, counterparties.pick(rng), day, rng, txn_type, 3.2, 0.9))
        return txns


@PERSONAS.register
class DormantMule(PersonaStrategy):
    name = "dormant_mule"

    def opening_balance(self, rng):
        return round(float(rng.uniform(0, 200)), 2)

    def daily_transactions(self, account, day, counterparties, rng):
        txns = []
        for _ in range(int(rng.poisson(0.05))):
            txns.append(self._outbound(account, counterparties.pick(rng), day, rng, "PAYMENT", 2.5, 0.6))
        return txns
