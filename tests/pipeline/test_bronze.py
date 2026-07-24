import csv
from pathlib import Path

import pandas as pd
import pytest

from pipeline.bronze import AUDIT_COLUMNS, SchemaViolation, ingest_batch, load_contract

CONTRACT = "config/schemas/bronze_transactions.json"


def batch_files(raw_dir: Path) -> list[Path]:
    return sorted((raw_dir / "batches").glob("batch_*.csv"))


@pytest.fixture()
def bronze_path(tmp_path):
    return str(tmp_path / "bronze" / "transactions")


def test_contract_matches_generator_output(generated):
    raw_dir, _ = generated
    header = batch_files(raw_dir)[0].read_text().splitlines()[0].split(",")
    contract_names = [c["name"] for c in load_contract(CONTRACT)]
    assert header == contract_names


def test_ingest_preserves_rows_and_adds_audit_columns(spark, generated, bronze_path):
    raw_dir, _ = generated
    batch = batch_files(raw_dir)[0]
    stats = ingest_batch(spark, str(batch), bronze_path, CONTRACT)

    df = spark.read.format("delta").load(bronze_path)
    csv_rows = len(pd.read_csv(batch))
    assert stats["rows_ingested"] == csv_rows
    assert df.count() == csv_rows

    contract_names = [c["name"] for c in load_contract(CONTRACT)]
    assert set(df.columns) == set(contract_names) | set(AUDIT_COLUMNS)

    first = df.limit(1).collect()[0]
    assert first["batch_id"] == batch.stem.removeprefix("batch_")
    assert first["source_file"] == batch.name
    assert first["ingested_at"] is not None


def test_bronze_stores_raw_strings(spark, generated, bronze_path):
    raw_dir, _ = generated
    ingest_batch(spark, str(batch_files(raw_dir)[0]), bronze_path, CONTRACT)
    df = spark.read.format("delta").load(bronze_path)
    business_types = {
        f.name: f.dataType.simpleString() for f in df.schema.fields if f.name not in AUDIT_COLUMNS
    }
    assert set(business_types.values()) == {"string"}


def test_reingest_same_batch_is_idempotent(spark, generated, bronze_path):
    raw_dir, _ = generated
    batch = str(batch_files(raw_dir)[0])
    ingest_batch(spark, batch, bronze_path, CONTRACT)
    count_first = spark.read.format("delta").load(bronze_path).count()
    ingest_batch(spark, batch, bronze_path, CONTRACT)
    assert spark.read.format("delta").load(bronze_path).count() == count_first


def test_batches_partition_by_batch_id(spark, generated, bronze_path):
    raw_dir, _ = generated
    for batch in batch_files(raw_dir)[:2]:
        ingest_batch(spark, str(batch), bronze_path, CONTRACT)
    df = spark.read.format("delta").load(bronze_path)
    assert df.select("batch_id").distinct().count() == 2
    assert any(p.name.startswith("batch_id=") for p in Path(bronze_path).iterdir())


def test_all_generated_batches_ingest_completely(spark, generated, bronze_path):
    raw_dir, _ = generated
    total = 0
    for batch in batch_files(raw_dir):
        total += ingest_batch(spark, str(batch), bronze_path, CONTRACT)["rows_ingested"]
    assert spark.read.format("delta").load(bronze_path).count() == total
    assert total == sum(len(pd.read_csv(b)) for b in batch_files(raw_dir))


def _write_csv(path: Path, header: list[str]) -> Path:
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerow(["x"] * len(header))
    return path


def test_extra_column_fails_the_batch(spark, tmp_path, bronze_path):
    names = [c["name"] for c in load_contract(CONTRACT)]
    bad = _write_csv(tmp_path / "batch_2026-01-01.csv", names + ["surprise"])
    with pytest.raises(SchemaViolation, match="surprise"):
        ingest_batch(spark, str(bad), bronze_path, CONTRACT)


def test_missing_column_fails_the_batch(spark, tmp_path, bronze_path):
    names = [c["name"] for c in load_contract(CONTRACT)]
    bad = _write_csv(tmp_path / "batch_2026-01-01.csv", [n for n in names if n != "amount"])
    with pytest.raises(SchemaViolation, match="amount"):
        ingest_batch(spark, str(bad), bronze_path, CONTRACT)


def test_reordered_columns_fail_the_batch(spark, tmp_path, bronze_path):
    names = [c["name"] for c in load_contract(CONTRACT)]
    reordered = [names[1], names[0]] + names[2:]
    bad = _write_csv(tmp_path / "batch_2026-01-01.csv", reordered)
    with pytest.raises(SchemaViolation):
        ingest_batch(spark, str(bad), bronze_path, CONTRACT)


def test_nothing_written_when_batch_rejected(spark, tmp_path, bronze_path):
    names = [c["name"] for c in load_contract(CONTRACT)]
    bad = _write_csv(tmp_path / "batch_2026-01-01.csv", names + ["surprise"])
    with pytest.raises(SchemaViolation):
        ingest_batch(spark, str(bad), bronze_path, CONTRACT)
    assert not Path(bronze_path).exists()
