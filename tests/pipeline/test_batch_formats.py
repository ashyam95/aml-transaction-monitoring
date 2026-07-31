"""Bronze ingests CSV or parquet, and cannot tell the difference afterwards.

The batch file is the pipeline's front door, and the format it arrives in is a
property of the source system, not of the pipeline. So the contract is:

* the same rows produce the same Bronze table either way — byte for byte
* the structural gate still fires, but reads the schema from where that format
  keeps it: a line of text for CSV, the footer for parquet
* nothing silently ingests twice when both formats are present

Parquet batches carry *string* columns, the same as the CSV. That is
deliberate. Bronze stores raw strings because a value that fails typing is
evidence, and typed parquet would make `cast:amount` unreachable — the producer
could never write a malformed amount in the first place. See
docs/concepts/schema-enforcement.md for what that trade actually costs.
"""

import pandas as pd
import pytest

from pipeline.bronze import SchemaViolation, ingest_all, ingest_batch

CONTRACT = "config/schemas/bronze_transactions.json"


@pytest.fixture(scope="module")
def one_batch(generated):
    """The first generated CSV batch, as a DataFrame plus its path."""
    raw_dir, _ = generated
    path = sorted((raw_dir / "batches").glob("batch_*.csv"))[0]
    return path, pd.read_csv(path, dtype=str)


def write_parquet(frame: pd.DataFrame, path):
    """A batch in parquet, with the same string columns the CSV has."""
    frame.astype("string").to_parquet(path, index=False)
    return path


class TestTheFormatDoesNotChangeTheData:
    def test_parquet_and_csv_produce_identical_bronze_rows(self, spark, one_batch, tmp_path):
        csv_path, frame = one_batch
        parquet_path = write_parquet(frame, tmp_path / csv_path.name.replace(".csv", ".parquet"))

        from_csv = tmp_path / "bronze_csv"
        from_parquet = tmp_path / "bronze_parquet"
        ingest_batch(spark, str(csv_path), str(from_csv), CONTRACT)
        ingest_batch(spark, str(parquet_path), str(from_parquet), CONTRACT)

        # source_file and ingested_at differ by construction; everything the
        # contract describes must not.
        business = [c for c in frame.columns]
        csv_rows = spark.read.format("delta").load(str(from_csv)).select(*business).collect()
        parquet_rows = spark.read.format("delta").load(str(from_parquet)).select(*business).collect()
        assert sorted(map(tuple, csv_rows)) == sorted(map(tuple, parquet_rows))

    def test_the_batch_id_comes_out_the_same(self, spark, one_batch, tmp_path):
        csv_path, frame = one_batch
        parquet_path = write_parquet(frame, tmp_path / csv_path.name.replace(".csv", ".parquet"))
        stats = ingest_batch(spark, str(parquet_path), str(tmp_path / "bronze"), CONTRACT)
        assert stats["batch_id"] == csv_path.stem.removeprefix("batch_")
        assert stats["rows_ingested"] == len(frame)


class TestTheGateStillFires:
    """Same contract, but the schema is read from where the format keeps it."""

    def test_a_missing_column_is_caught_in_parquet(self, spark, one_batch, tmp_path):
        _, frame = one_batch
        path = write_parquet(frame.drop(columns=["channel"]), tmp_path / "batch_2026-01-01.parquet")
        with pytest.raises(SchemaViolation, match="channel"):
            ingest_batch(spark, str(path), str(tmp_path / "bronze"), CONTRACT)

    def test_an_extra_column_is_caught_in_parquet(self, spark, one_batch, tmp_path):
        _, frame = one_batch
        extra = frame.assign(sneaky="x")
        path = write_parquet(extra, tmp_path / "batch_2026-01-01.parquet")
        with pytest.raises(SchemaViolation, match="sneaky"):
            ingest_batch(spark, str(path), str(tmp_path / "bronze"), CONTRACT)

    def test_reordered_columns_are_caught_in_parquet(self, spark, one_batch, tmp_path):
        """The failure CSV is worst at: a reorder reads as valid data in the
        wrong columns unless something compares order."""
        _, frame = one_batch
        columns = list(frame.columns)
        swapped = frame[[columns[1], columns[0], *columns[2:]]]
        path = write_parquet(swapped, tmp_path / "batch_2026-01-01.parquet")
        with pytest.raises(SchemaViolation, match="order"):
            ingest_batch(spark, str(path), str(tmp_path / "bronze"), CONTRACT)


class TestMixedDirectories:
    def test_ingest_all_picks_up_parquet_batches(self, spark, one_batch, tmp_path):
        _, frame = one_batch
        batches = tmp_path / "batches"
        batches.mkdir()
        write_parquet(frame, batches / "batch_2026-01-01.parquet")
        write_parquet(frame, batches / "batch_2026-01-02.parquet")

        stats = ingest_all(spark, str(batches), str(tmp_path / "bronze"), CONTRACT)
        assert {s["batch_id"] for s in stats} == {"2026-01-01", "2026-01-02"}

    def test_one_batch_in_two_formats_is_an_error(self, spark, one_batch, tmp_path):
        """Ingesting both would double-count the day, and the reconciliation
        totals would disagree with a source system that only sent it once."""
        csv_path, frame = one_batch
        batches = tmp_path / "batches"
        batches.mkdir()
        frame.to_csv(batches / "batch_2026-01-01.csv", index=False)
        write_parquet(frame, batches / "batch_2026-01-01.parquet")

        with pytest.raises(ValueError, match="2026-01-01"):
            ingest_all(spark, str(batches), str(tmp_path / "bronze"), CONTRACT)
