"""Write simulation output: daily batch CSVs plus the sealed ground-truth answer key."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import pandas as pd

from datagen.simulator import SimulationResult


def write_outputs(result: SimulationResult, out_dir: str | Path) -> None:
    out_dir = Path(out_dir)
    batches_dir = out_dir / "batches"
    truth_dir = out_dir / "ground_truth"
    batches_dir.mkdir(parents=True, exist_ok=True)
    truth_dir.mkdir(parents=True, exist_ok=True)

    # Batches are keyed by processing date (the source system's extract day),
    # not event_ts — a corrupted timestamp must not move a row between files.
    processing_day = result.transactions["txn_id"].map(result.processing_dates)
    for day, batch in result.transactions.groupby(processing_day):
        batch.to_csv(batches_dir / f"batch_{day.isoformat()}.csv", index=False)

    pd.DataFrame([asdict(a) for a in result.accounts]).to_csv(out_dir / "accounts.csv", index=False)
    pd.DataFrame([asdict(c) for c in result.customers]).to_csv(out_dir / "customers.csv", index=False)

    labels = pd.DataFrame(
        [
            {
                "scenario_id": label.scenario_id,
                "scenario_type": label.scenario_type,
                "account_ids": ";".join(label.account_ids),
                "txn_ids": ";".join(label.txn_ids),
                "params_json": json.dumps(label.params),
            }
            for label in result.labels
        ],
        columns=["scenario_id", "scenario_type", "account_ids", "txn_ids", "params_json"],
    )
    labels.to_csv(truth_dir / "labels.csv", index=False)

    corruptions = pd.DataFrame(
        [asdict(r) for r in result.corruptions],
        columns=["txn_id", "corruption_type", "field"],
    )
    corruptions.to_csv(truth_dir / "corruptions.csv", index=False)
