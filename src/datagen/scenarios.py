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
    ) -> tuple[list[Transaction], GroundTruthLabel]: ...


@SCENARIOS.register
class StructuringScenario(ScenarioStrategy):
    """k cash deposits, each just under the reporting threshold, inside one window."""

    name = "structuring"

    def inject(self, scenario_id, accounts, config, params, rng):
        mules = [a for a in accounts if a.persona == "dormant_mule"]
        target = _pick(rng, mules or accounts)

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
