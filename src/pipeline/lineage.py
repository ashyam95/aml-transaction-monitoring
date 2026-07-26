"""Provenance: which run wrote which version of which table, from which input.

Three things already record *something* about where data came from: the audit
columns on every row (`batch_id`, `source_file`, `ingested_at`), the JSONL
event log, and Delta's transaction log. None of them alone answers the
question an investigator actually asks — *which run produced the version of
`gold.sar_candidates` I reviewed last Tuesday, and which input files fed it?*
The row columns are per-row, the event log is a flat file that joins to
nothing, and the transaction log knows a commit happened but not what the
pipeline called it.

The fix is to stamp the pipeline's own identity into the commit itself, via
Delta's `userMetadata` write option, and then derive a queryable table from
`DESCRIBE HISTORY`. Provenance that lives in the table's own log travels with
the table: copy the directory, and its history comes along. That is the same
mechanism OpenLineage integrations and managed catalogs key on, and it is the
layer this project builds by hand.

Scope, honestly: this is **run and version provenance**, not column-level
lineage. It answers "what produced these bytes"; it does not answer "which
upstream column does `orig_name_hash` derive from". See
docs/concepts/lineage-and-time-travel.md for how the layers differ and how
column lineage is captured in practice.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from functools import reduce
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Pipeline stages that write Delta tables: stage name -> what it does. Every
# write stamps its stage, so the transaction log alone explains itself. A new
# write path that forgets to stamp fails tests/pipeline/test_lineage.py.
STAGES: dict[str, str] = {
    "bronze_ingest": "raw batch CSV -> bronze.transactions",
    "silver_split": "bronze.transactions -> silver.transactions + silver.quarantine",
    "detection": "silver.transactions -> gold.sar_candidates",
    "reconciliation": "control totals across layers -> gold.reconciliation",
    "dimension_publish": "accounts.csv -> silver.accounts, masked per the PII registry",
}

# Tables the pipeline writes: logical name -> path relative to the lake root.
# ops.lineage is deliberately absent — it is derived *about* these tables and
# rebuilt from scratch each run, so it is not itself a pipeline stage.
PIPELINE_TABLES: dict[str, str] = {
    "bronze.transactions": "bronze/transactions",
    "silver.transactions": "silver/transactions",
    "silver.quarantine": "silver/quarantine",
    "silver.accounts": "silver/accounts",
    "gold.sar_candidates": "gold/sar_candidates",
    "gold.reconciliation": "gold/reconciliation",
}

LINEAGE_PATH = "ops/lineage"

# Schema of ops.lineage: column -> meaning. build_lineage() selects in this
# order, so the constant is load-bearing and the generated data dictionary
# describes the table that is actually written.
LINEAGE_COLUMNS: dict[str, str] = {
    "table": "logical table name, e.g. `silver.transactions`",
    "version": "Delta version this commit produced",
    "committed_at": "when the commit landed, read from the transaction log",
    "operation": "Delta operation recorded for the commit, e.g. `WRITE`",
    "run_id": "pipeline run that made the write",
    "stage": "pipeline stage that made the write (see `STAGES`)",
    "batch_id": "processing date the write belongs to; null for whole-table writes",
    "source_file": "input file the rows came from; null past Bronze",
    "rows_written": "`numOutputRows` from the commit metrics, when Delta recorded it",
}

_METADATA_FIELDS = ("run_id", "stage", "batch_id", "source_file")
_METADATA_SCHEMA = StructType([StructField(name, StringType(), True) for name in _METADATA_FIELDS])


def new_run_id() -> str:
    """A run identity: sortable wall-clock prefix, random suffix for uniqueness."""
    return f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"


def commit_metadata(
    run_id: str,
    stage: str,
    batch_id: str | None = None,
    source_file: str | None = None,
) -> str:
    """The JSON blob stamped into a Delta commit. Absent fields are omitted."""
    fields = {"run_id": run_id, "stage": stage, "batch_id": batch_id, "source_file": source_file}
    return json.dumps({k: v for k, v in fields.items() if v is not None})


def parse_metadata(raw: str | None) -> dict:
    """Read a stamp back. Unstamped or unparseable commits yield {}."""
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def stamp(writer, run_log, stage: str, **fields):
    """Attach commit provenance to a Delta writer.

    A write made outside a logged run still gets an identity, so provenance is
    never blank — that id simply correlates with no event log.
    """
    run_id = getattr(run_log, "run_id", None) or new_run_id()
    return writer.option("userMetadata", commit_metadata(run_id=run_id, stage=stage, **fields))


def tables_in(lake_dir: str | Path) -> dict[str, str]:
    """The pipeline tables that actually exist under a lake root."""
    root = Path(lake_dir)
    found = {name: root / rel for name, rel in PIPELINE_TABLES.items()}
    return {name: str(path) for name, path in found.items() if (path / "_delta_log").exists()}


def table_history(spark: SparkSession, path: str) -> DataFrame:
    """Delta's commit history for one table, newest version first."""
    return DeltaTable.forPath(spark, path).history()


def read_as_of(
    spark: SparkSession,
    path: str,
    version: int | None = None,
    timestamp=None,
) -> DataFrame:
    """Read a table as it was, by version or by wall-clock time.

    Time travel reads the transaction log, not a backup: Delta resolves which
    files made up the table at that point and reads exactly those. It works
    only while those files survive — `VACUUM` past the retention horizon is
    what ends it.
    """
    if (version is None) == (timestamp is None):
        raise ValueError("pass exactly one of version= or timestamp=")
    reader = spark.read.format("delta")
    if version is not None:
        return reader.option("versionAsOf", version).load(path)
    return reader.option("timestampAsOf", str(timestamp)).load(path)


def build_lineage(
    spark: SparkSession,
    tables: dict[str, str],
    report_path: str,
    run_log=None,
) -> DataFrame:
    """Derive ops.lineage from the transaction logs of the given tables."""
    frames = []
    for name, path in tables.items():
        meta = F.from_json(F.col("userMetadata"), _METADATA_SCHEMA)
        history = table_history(spark, path).withColumn("_meta", meta)
        exprs = {
            "table": F.lit(name),
            "version": F.col("version").cast("long"),
            "committed_at": F.col("timestamp"),
            "operation": F.col("operation"),
            "run_id": F.col("_meta.run_id"),
            "stage": F.col("_meta.stage"),
            "batch_id": F.col("_meta.batch_id"),
            "source_file": F.col("_meta.source_file"),
            "rows_written": F.col("operationMetrics").getItem("numOutputRows").cast("long"),
        }
        # Indexing by LINEAGE_COLUMNS makes the documented schema authoritative:
        # an undocumented column cannot be written, and a documented one cannot
        # be silently dropped.
        frames.append(history.select(*[exprs[column].alias(column) for column in LINEAGE_COLUMNS]))

    lineage = reduce(lambda left, right: left.unionByName(right), frames).orderBy("table", "version")
    lineage.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(report_path)

    if run_log is not None:
        run_log.emit("lineage_built", tables=len(tables), commits=lineage.count())
    return lineage
