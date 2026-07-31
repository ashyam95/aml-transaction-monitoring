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


def _declared_columns(spark: SparkSession, source: Path) -> list[str]:
    """The columns the file says it has — read from wherever it keeps them.

    This is the substantive difference between the two formats. A CSV keeps its
    schema in a line of text, so we read that line; parquet keeps it in the
    file footer, so Spark reads it without touching a row. Same contract, same
    gate, different place to look.
    """
    if not source.exists():
        return []
    if source.suffix == ".parquet":
        return spark.read.parquet(str(source)).columns
    return source.read_text().splitlines()[0].split(",")


def _read_raw(spark: SparkSession, source: Path, contract_names: list[str]):
    """Every business column as a string, whatever the container.

    Bronze never casts — a value that fails typing is evidence — so parquet
    batches carry string columns too and the reader asks for nothing else.
    `cast(string)` is a no-op on a batch written that way and a deliberate
    flattening on one that was not.
    """
    if source.suffix == ".parquet":
        df = spark.read.parquet(str(source))
        return df.select(*[F.col(name).cast(StringType()).alias(name) for name in contract_names])
    raw_schema = StructType([StructField(name, StringType(), True) for name in contract_names])
    return spark.read.option("header", True).schema(raw_schema).csv(str(source))


def ingest_batch(
    spark: SparkSession,
    batch_path: str,
    bronze_path: str,
    contract_path: str,
    run_log=None,
) -> dict:
    source = Path(batch_path)
    batch_id = source.stem.removeprefix("batch_")
    contract_names = [c["name"] for c in load_contract(contract_path)]

    _validate_header(_declared_columns(spark, source), contract_names)

    df = (
        _read_raw(spark, source, contract_names)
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


BATCH_FORMATS = ("csv", "parquet")


def find_batches(batches_dir: str | Path) -> list[Path]:
    """Every batch file in the directory, in batch order, whatever its format.

    Deliberately discovered rather than configured. A `batch_format` setting on
    the reading side is a second place for the truth to live, and the failure
    when it disagrees with what the producer actually wrote is "the pipeline
    found no work" — which looks exactly like a quiet day.

    One batch arriving in two formats is refused instead of ingested twice:
    Bronze replaces by `batch_id`, so the second write would silently win and
    reconciliation would tie out against the wrong file.
    """
    directory = Path(batches_dir)
    found: dict[str, Path] = {}
    for path in sorted(directory.glob("batch_*")):
        if path.suffix.lstrip(".") not in BATCH_FORMATS:
            continue
        batch_id = path.stem.removeprefix("batch_")
        if batch_id in found:
            raise ValueError(
                f"batch {batch_id} arrived in two formats: {found[batch_id].name} and {path.name}. "
                "Ingesting both would double-count the day; keep one."
            )
        found[batch_id] = path
    return [found[key] for key in sorted(found)]


def ingest_all(
    spark: SparkSession, batches_dir: str, bronze_path: str, contract_path: str, run_log=None
) -> list[dict]:
    return [
        ingest_batch(spark, str(batch), bronze_path, contract_path, run_log=run_log)
        for batch in find_batches(batches_dir)
    ]
