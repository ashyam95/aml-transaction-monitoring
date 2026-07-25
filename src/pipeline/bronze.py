"""Bronze ingest: raw batch CSVs -> audited, structurally validated Delta.

Bronze enforces the *structure* of the contract (column names and order,
exactly) and stores every business column as a raw string. It never casts:
a value that fails typing is evidence, and evidence belongs in the audit
trail — typed casting happens in Silver, where failures route to quarantine.
"""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from pipeline.lineage import stamp

AUDIT_COLUMNS = ("batch_id", "source_file", "ingested_at")


class SchemaViolation(Exception):
    pass


def load_contract(path: str | Path) -> list[dict]:
    with open(path) as f:
        return json.load(f)["columns"]


def _validate_header(actual: list[str], contract_names: list[str]) -> None:
    if actual == contract_names:
        return
    extra = [c for c in actual if c not in contract_names]
    missing = [c for c in contract_names if c not in actual]
    problems = []
    if extra:
        problems.append(f"unexpected columns {extra}")
    if missing:
        problems.append(f"missing columns {missing}")
    if not problems:
        problems.append(f"column order mismatch: got {actual}")
    raise SchemaViolation("; ".join(problems))


def ingest_batch(
    spark: SparkSession,
    csv_path: str,
    bronze_path: str,
    contract_path: str,
    run_log=None,
) -> dict:
    source = Path(csv_path)
    batch_id = source.stem.removeprefix("batch_")
    contract_names = [c["name"] for c in load_contract(contract_path)]

    header = source.read_text().splitlines()[0].split(",") if source.exists() else []
    _validate_header(header, contract_names)

    raw_schema = StructType([StructField(name, StringType(), True) for name in contract_names])
    df = (
        spark.read.option("header", True)
        .schema(raw_schema)
        .csv(str(source))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("source_file", F.lit(source.name))
        .withColumn("ingested_at", F.current_timestamp())
    )
    rows = df.count()

    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"batch_id = '{batch_id}'")
        .partitionBy("batch_id")
    )
    stamp(writer, run_log, "bronze_ingest", batch_id=batch_id, source_file=source.name).save(bronze_path)
    stats = {"batch_id": batch_id, "rows_ingested": rows}
    if run_log is not None:
        run_log.emit("bronze_batch_ingested", **stats)
    return stats


def ingest_all(
    spark: SparkSession, batches_dir: str, bronze_path: str, contract_path: str, run_log=None
) -> list[dict]:
    return [
        ingest_batch(spark, str(batch), bronze_path, contract_path, run_log=run_log)
        for batch in sorted(Path(batches_dir).glob("batch_*.csv"))
    ]
