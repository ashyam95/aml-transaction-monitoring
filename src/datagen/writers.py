"""Write simulation output: daily batch CSVs plus the sealed ground-truth answer key."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import pandas as pd

from datagen.simulator import SimulationResult

BATCH_FORMATS = ("csv", "parquet")


def _canonical_text(batch):
    """Render timestamps once, explicitly, before either writer sees them.

    Left to the writers, a timestamp's text is not stable. `to_csv` formats in
    *chunks* and decides per chunk whether to print fractional seconds, so one
    file can hold both `07:00:00` and `07:00:00.000000` — a stress batch had
    28,568 of the first and 13,325 of the second. Arrow, used on the parquet
    path, renders microseconds unconditionally, and whether that path is taken
    at all depends on pyarrow merely being installed.

    None of that is data: every timestamp this generator makes is a whole
    number of seconds. But it means the bytes on disk depended on chunk
    boundaries and on the environment, and the two formats could never be
    compared. `isoformat` fixes one representation — fractional seconds only
    when there are any — and both writers start from it.
    """
    text = batch.copy()
    for column in text.columns:
        if pd.api.types.is_datetime64_any_dtype(text[column]):
            text[column] = text[column].map(lambda ts: None if pd.isna(ts) else ts.isoformat(sep=" "))
    return text


def _write_batch(batch, path_without_suffix: Path, batch_format: str) -> None:
    """One day's rows, in the format the simulated source system emits.

    Parquet is written with **string** columns, matching the CSV exactly. That
    looks odd until you remember what these files are for: the corruption pass
    deliberately produces values that do not fit their declared type, and a
    typed parquet column simply cannot hold them — the producer would fail
    writing, so `cast:amount` and `cast:event_ts` could never occur downstream.
    Keeping the columns as strings preserves the whole failure surface and
    makes the two formats genuinely comparable. The trade-off is discussed in
    docs/concepts/schema-enforcement.md.
    """
    text = _canonical_text(batch)
    if batch_format == "csv":
        text.to_csv(path_without_suffix.with_suffix(".csv"), index=False)
    else:
        text.astype("string").to_parquet(path_without_suffix.with_suffix(".parquet"), index=False)


def write_outputs(result: SimulationResult, out_dir: str | Path, batch_format: str = "csv") -> None:
    if batch_format not in BATCH_FORMATS:
        raise ValueError(f"unknown batch_format {batch_format!r}; expected one of {list(BATCH_FORMATS)}")
    out_dir = Path(out_dir)
    batches_dir = out_dir / "batches"
    truth_dir = out_dir / "ground_truth"
    batches_dir.mkdir(parents=True, exist_ok=True)
    truth_dir.mkdir(parents=True, exist_ok=True)

    # Batches are keyed by processing date (the source system's extract day),
    # not event_ts — a corrupted timestamp must not move a row between files.
    # One date per row, positionally aligned: two rows sharing a txn_id (a
    # replay and the row it copies) can legitimately travel in different files.
    processing_day = pd.Series(result.processing_dates, index=result.transactions.index)
    for day, batch in result.transactions.groupby(processing_day):
        _write_batch(batch, batches_dir / f"batch_{day.isoformat()}", batch_format)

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
