import pandas as pd

from datagen.simulator import Simulator
from datagen.writers import write_outputs


def test_writes_batches_accounts_and_ground_truth(small_config, tmp_path):
    result = Simulator(small_config).run()
    write_outputs(result, tmp_path)

    batch_files = sorted((tmp_path / "batches").glob("batch_*.csv"))
    n_days = result.transactions["event_ts"].dt.date.nunique()
    assert len(batch_files) == n_days

    total_rows = sum(len(pd.read_csv(f)) for f in batch_files)
    assert total_rows == len(result.transactions)

    assert (tmp_path / "accounts.csv").exists()
    customers = pd.read_csv(tmp_path / "customers.csv")
    assert len(customers) == len(result.customers)
    labels = pd.read_csv(tmp_path / "ground_truth" / "labels.csv")
    assert len(labels) == len(result.labels)
    corruptions = pd.read_csv(tmp_path / "ground_truth" / "corruptions.csv")
    assert len(corruptions) == len(result.corruptions)
