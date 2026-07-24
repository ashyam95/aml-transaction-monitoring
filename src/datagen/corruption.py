"""Corruption strategies: deliberate, logged data damage mimicking extract failures."""

from __future__ import annotations

import copy
from abc import ABC, abstractmethod
from datetime import timedelta
from typing import ClassVar

import numpy as np

from datagen.models import CorruptionRecord, Transaction
from datagen.registry import Registry

CORRUPTIONS = Registry("corruption")


class CorruptionStrategy(ABC):
    name: ClassVar[str]

    @abstractmethod
    def apply(
        self,
        txns: list[Transaction],
        rate: float,
        protected: set[str],
        rng: np.random.Generator,
    ) -> tuple[list[Transaction], list[CorruptionRecord]]: ...


@CORRUPTIONS.register
class NullFieldsCorruption(CorruptionStrategy):
    """Null out one required field, as a flaky upstream extract would."""

    name = "null_fields"
    candidate_fields = ("dest_account", "amount", "orig_account")

    def apply(self, txns, rate, protected, rng):
        records = []
        for txn in txns:
            if txn.txn_id in protected or rng.random() >= rate:
                continue
            nullable = [f for f in self.candidate_fields if getattr(txn, f) is not None]
            if not nullable:
                continue
            target_field = nullable[int(rng.integers(0, len(nullable)))]
            setattr(txn, target_field, None)
            records.append(CorruptionRecord(txn.txn_id, self.name, target_field))
        return txns, records


@CORRUPTIONS.register
class NonpositiveAmountCorruption(CorruptionStrategy):
    """Flip an amount negative (or zero) — a sign-handling bug upstream."""

    name = "nonpositive_amount"

    def apply(self, txns, rate, protected, rng):
        records = []
        for txn in txns:
            if txn.txn_id in protected or txn.amount is None or rng.random() >= rate:
                continue
            txn.amount = 0.0 if rng.random() < 0.2 else -abs(txn.amount)
            records.append(CorruptionRecord(txn.txn_id, self.name, "amount"))
        return txns, records


@CORRUPTIONS.register
class FutureTimestampCorruption(CorruptionStrategy):
    """Push the event timestamp 1-10 years into the future — clock or parsing bug."""

    name = "future_timestamp"

    def apply(self, txns, rate, protected, rng):
        records = []
        for txn in txns:
            if txn.txn_id in protected or rng.random() >= rate:
                continue
            txn.event_ts = txn.event_ts + timedelta(days=int(rng.integers(365, 3651)))
            records.append(CorruptionRecord(txn.txn_id, self.name, "event_ts"))
        return txns, records


@CORRUPTIONS.register
class UnknownAccountCorruption(CorruptionStrategy):
    """Point one side of the transaction at an account that does not exist."""

    name = "unknown_account"

    def apply(self, txns, rate, protected, rng):
        records = []
        for txn in txns:
            if txn.txn_id in protected or rng.random() >= rate:
                continue
            candidates = [f for f in ("orig_account", "dest_account") if getattr(txn, f) is not None]
            if not candidates:
                continue
            target_field = candidates[int(rng.integers(0, len(candidates)))]
            # ACC9xxxxx sits far above any generated ACC0nnnnn id.
            setattr(txn, target_field, f"ACC9{int(rng.integers(0, 100000)):05d}")
            records.append(CorruptionRecord(txn.txn_id, self.name, target_field))
        return txns, records


@CORRUPTIONS.register
class BalanceBreakCorruption(CorruptionStrategy):
    """Shift a stamped after-balance so it no longer ties out with the amount."""

    name = "balance_break"

    def apply(self, txns, rate, protected, rng):
        records = []
        for txn in txns:
            if txn.txn_id in protected or rng.random() >= rate:
                continue
            candidates = [
                f for f in ("orig_balance_after", "dest_balance_after") if getattr(txn, f) is not None
            ]
            if not candidates:
                continue
            target_field = candidates[int(rng.integers(0, len(candidates)))]
            offset = float(rng.uniform(50, 5000)) * (1 if rng.random() < 0.5 else -1)
            setattr(txn, target_field, round(getattr(txn, target_field) + offset, 2))
            records.append(CorruptionRecord(txn.txn_id, self.name, target_field))
        return txns, records


@CORRUPTIONS.register
class DuplicateTxnCorruption(CorruptionStrategy):
    """Replay a row with the same txn_id — feeds Silver's dedup logic."""

    name = "duplicate_txn"

    def apply(self, txns, rate, protected, rng):
        out = list(txns)
        records = []
        for txn in txns:
            if txn.txn_id in protected or rng.random() >= rate:
                continue
            out.append(copy.deepcopy(txn))
            records.append(CorruptionRecord(txn.txn_id, self.name))
        return out, records
