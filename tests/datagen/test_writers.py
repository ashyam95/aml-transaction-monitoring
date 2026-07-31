from datetime import date, timedelta

import pandas as pd
import pytest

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


class TestBatchFormat:
    """The generator can emit parquet batches; everything else is unchanged.

    The format belongs to the source system being simulated, so it is a knob on
    the generator rather than a property of the pipeline that reads it.
    """

    def test_csv_is_the_default(self, small_config, tmp_path):
        result = Simulator(small_config).run()
        write_outputs(result, tmp_path)
        assert sorted(p.suffix for p in (tmp_path / "batches").glob("batch_*"))[:1] == [".csv"]

    def test_parquet_batches_are_written(self, small_config, tmp_path):
        result = Simulator(small_config).run()
        write_outputs(result, tmp_path, batch_format="parquet")

        batches = sorted((tmp_path / "batches").glob("batch_*.parquet"))
        assert batches, "no parquet batches written"
        assert not list((tmp_path / "batches").glob("batch_*.csv")), "wrote both formats"
        assert sum(len(pd.read_parquet(b)) for b in batches) == len(result.transactions)

    def test_parquet_holds_the_same_values_as_csv(self, small_config, tmp_path):
        """Same rows, different container — compared **cell by cell**.

        An earlier version of this test checked only the column list and the
        row count, and passed while the two formats disagreed on every
        timestamp: `to_csv` writes `2026-01-01 07:00:00`, while stringifying a
        datetime column renders `...07:00:00.000000`. Shape assertions are not
        equivalence assertions.
        """
        import numpy as np

        result = Simulator(small_config).run()
        write_outputs(result, tmp_path / "as_csv")
        write_outputs(result, tmp_path / "as_parquet", batch_format="parquet")

        csv_rows = pd.concat(
            [pd.read_csv(p, dtype=str) for p in sorted((tmp_path / "as_csv" / "batches").glob("*.csv"))]
        ).reset_index(drop=True)
        parquet_rows = pd.concat(
            [
                pd.read_parquet(p).astype("string")
                for p in sorted((tmp_path / "as_parquet" / "batches").glob("*.parquet"))
            ]
        ).reset_index(drop=True)

        assert list(csv_rows.columns) == list(parquet_rows.columns)
        assert len(csv_rows) == len(parquet_rows)
        for column in csv_rows.columns:
            left = np.asarray(csv_rows[column].fillna(""), dtype=object)
            right = np.asarray(parquet_rows[column].fillna(""), dtype=object)
            differing = int((left != right).sum())
            assert not differing, (
                f"{column}: {differing} cells differ between the formats, "
                f"e.g. csv={left[left != right][0]!r} parquet={right[left != right][0]!r}"
            )

    def test_an_unknown_format_fails_loudly(self, small_config, tmp_path):
        """Silently falling back to CSV would produce a lake nobody asked for."""
        result = Simulator(small_config).run()
        with pytest.raises(ValueError, match="orc"):
            write_outputs(result, tmp_path, batch_format="orc")


class TestTimestampTextIsStable:
    """A timestamp's text must depend on its value and nothing else.

    Left to the writers it did not. `to_csv` formats in *chunks* and decides
    per chunk whether to print fractional seconds, so a chunk containing one
    genuinely sub-second value padded every other timestamp in it: a stress
    batch held 28,568 as `07:00:00` and 13,325 as `07:00:00.000000`, from one
    column. Arrow, on the parquet path, pads unconditionally — and is used only
    because pyarrow happens to be installed.

    Sub-second timestamps are real here (layering hops advance by a fractional
    number of minutes), so the invariant is not "one format per file". It is
    that the text follows the value: padding where there is no fraction is
    noise, and dropping one would be data loss.
    """

    def _event_ts(self, path, reader):
        return [str(v) for v in reader(path)["event_ts"].astype("string").fillna("") if v]

    def test_whole_seconds_are_never_padded(self, small_config, tmp_path):
        for fmt, pattern, reader in (
            ("csv", "*.csv", lambda p: pd.read_csv(p, dtype=str)),
            ("parquet", "*.parquet", pd.read_parquet),
        ):
            out = tmp_path / fmt
            write_outputs(Simulator(small_config).run(), out, batch_format=fmt)
            for batch in sorted((out / "batches").glob(pattern)):
                padded = [v for v in self._event_ts(batch, reader) if v.endswith(".000000")]
                assert not padded, f"{fmt}/{batch.name} pads whole seconds: {padded[:2]}"

    def test_sub_second_precision_survives(self, small_config, tmp_path):
        """The fixture contains genuinely fractional timestamps; canonicalising
        must not quietly truncate them to the second."""
        result = Simulator(small_config).run()
        expected = result.transactions["event_ts"]
        assert (expected.dt.microsecond != 0).any(), "fixture has no sub-second timestamps to protect"

        write_outputs(result, tmp_path, batch_format="parquet")
        written = [
            v
            for b in sorted((tmp_path / "batches").glob("*.parquet"))
            for v in self._event_ts(b, pd.read_parquet)
        ]
        assert [v for v in written if "." in v], "every fraction was truncated away"
