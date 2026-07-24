"""Corruption strategies: deliberate, logged data damage mimicking extract failures."""

from __future__ import annotations

import copy
from abc import ABC, abstractmethod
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
