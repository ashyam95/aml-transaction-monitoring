from datetime import date, timedelta

import pandas as pd

from datagen.simulator import Simulator
from datagen.writers import write_outputs


def test_writes_batches_accounts_and_ground_truth(small_config, tmp_path):
    result = Simulator(small_config).run()
    write_outputs(result, tmp_path)

    batch_files = sorted((tmp_path / "batches").glob("batch_*.csv"))
    n_processing_days = len({result.processing_dates[t] for t in result.transactions["txn_id"]})
    assert len(batch_files) == n_processing_days

    total_rows = sum(len(pd.read_csv(f)) for f in batch_files)
    assert total_rows == len(result.transactions)

    assert (tmp_path / "accounts.csv").exists()
    customers = pd.read_csv(tmp_path / "customers.csv")
    assert len(customers) == len(result.customers)
    labels = pd.read_csv(tmp_path / "ground_truth" / "labels.csv")
    assert len(labels) == len(result.labels)
    corruptions = pd.read_csv(tmp_path / "ground_truth" / "corruptions.csv")
    assert len(corruptions) == len(result.corruptions)


def test_batches_are_keyed_by_processing_date_not_event_ts(small_config, tmp_path):
    # A future_timestamp-corrupted row must stay in its original day's batch,
    # like a real processing-date-keyed extract — not teleport into its own
    # far-future batch file named after the corrupted event timestamp.
    result = Simulator(small_config).run()
    write_outputs(result, tmp_path)

    sim_end = small_config.start_date + timedelta(days=small_config.n_days)
    batch_dates = [
        date.fromisoformat(f.stem.removeprefix("batch_")) for f in (tmp_path / "batches").glob("batch_*.csv")
    ]
    assert batch_dates, "no batch files written"
    for d in batch_dates:
        assert small_config.start_date <= d < sim_end

    future_ids = {r.txn_id for r in result.corruptions if r.corruption_type == "future_timestamp"}
    assert future_ids, "fixture should contain future_timestamp corruption"
    for f in (tmp_path / "batches").glob("batch_*.csv"):
        batch = pd.read_csv(f)
        rows = batch[batch["txn_id"].isin(future_ids)]
        for ts in rows["event_ts"]:
            assert pd.Timestamp(ts).date() > date.fromisoformat(f.stem.removeprefix("batch_"))
