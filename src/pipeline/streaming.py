"""Bronze ingest driven by a stream instead of a loop.

The batch path walks a directory; this waits for files to appear. The rows are
identical — `tests/pipeline/test_streaming_bronze.py` pins that — and what
changes is everything around them.

**The schema is still given, not inferred.** A streaming file source cannot
infer a schema at all without `spark.sql.streaming.schemaInference`, and even
where it can, inference means the shape of the table depends on whichever file
happened to arrive first. The contract supplies it, exactly as in batch.

**`foreachBatch` hands back a batch DataFrame.** Each micro-batch is a normal,
static DataFrame, so batch code runs unchanged inside it. That is the bridge
between the two worlds, and it is also the trap: an operation that means
"across the whole table" now means "within this micro-batch". Bronze does not
have that problem — it only adds audit columns. Silver's first-seen dedup does,
which is why `stream_silver` hands over batch *ids* rather than rows; see its
docstring, because the reasoning is the interesting part of this module.

**Exactly-once is a property of the sink.** The checkpoint remembers which
files were consumed, so a restart does not re-read them. It does not, on its
own, stop a *write* from repeating: a driver that dies after committing data
but before recording progress will re-run that micro-batch. Delta's
`txnAppId`/`txnVersion` make the repeat a no-op — the table records which
(application, batch) pairs it has already accepted and ignores a duplicate.
Checkpoint for re-reads, transactional idempotency for re-writes; you need
both, and only together do they add up to what people mean by exactly-once.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from pipeline.bronze import load_contract
from pipeline.lineage import stamp

DEFAULT_APP_ID = "aml-bronze-stream"


def _batch_id_from_path(column):
    """`.../batch_2026-01-05.csv` -> `2026-01-05`.

    Bronze's batch_id comes from the file name in batch mode too. Deriving it
    per row keeps a micro-batch free to span several files, which it will as
    soon as a backlog builds up.
    """
    return F.regexp_extract(column, r"batch_([0-9]{4}-[0-9]{2}-[0-9]{2})\.", 1)


def write_micro_batch(
    frame: DataFrame,
    bronze_path: str,
    *,
    app_id: str = DEFAULT_APP_ID,
    batch_number: int,
    run_log=None,
) -> None:
    """Append one micro-batch to Bronze, idempotently.

    `txnAppId` + `txnVersion` are the whole point: Delta records the highest
    batch number it has accepted from this application and silently ignores
    anything at or below it. Re-running micro-batch 7 after a crash writes
    nothing; micro-batch 8 still lands.
    """
    writer = (
        frame.write.format("delta")
        .mode("append")
        .partitionBy("batch_id")
        .option("txnAppId", app_id)
        .option("txnVersion", batch_number)
    )
    stamp(writer, run_log, "bronze_stream", batch_id=str(batch_number)).save(bronze_path)


def stream_bronze(
    spark: SparkSession,
    landing_dir: str,
    bronze_path: str,
    contract_path: str,
    *,
    checkpoint_dir: str,
    once: bool = False,
    max_files_per_trigger: int = 1,
    trigger_seconds: float = 2.0,
    app_id: str = DEFAULT_APP_ID,
    run_log=None,
):
    """Ingest whatever lands in `landing_dir` into Bronze.

    Two trigger modes, and the difference is not cosmetic. `once=True` uses
    `availableNow`: drain what is on disk right now, then stop — a scheduled
    catch-up, and the only shape a test can assert on without sleeping.
    Otherwise it runs on a `processingTime` trigger and keeps waiting, which is
    what "streaming" usually means and what never terminates on its own.

    `max_files_per_trigger` bounds a micro-batch. Without it, a stream started
    against a full landing directory reads *everything* in one trigger, which
    is a batch job wearing a stream's clothes — and the first thing to surprise
    someone watching a backlog drain.
    """
    contract_names = [c["name"] for c in load_contract(contract_path)]
    schema = StructType([StructField(name, StringType(), True) for name in contract_names])

    reader = (
        spark.readStream.schema(schema)
        .option("header", True)
        .option("maxFilesPerTrigger", max_files_per_trigger)
    )
    # The landing directory holds one format; the batch path refuses a mix and
    # so does this, by only ever being pointed at one.
    fmt = "parquet" if any(Path(landing_dir).glob("*.parquet")) else "csv"
    stream = reader.format(fmt).load(landing_dir) if fmt == "csv" else reader.parquet(landing_dir)

    stamped = (
        stream.withColumn("source_file", F.col("_metadata.file_name"))
        .withColumn("batch_id", _batch_id_from_path(F.col("_metadata.file_path")))
        .withColumn("ingested_at", F.current_timestamp())
        .select(*contract_names, "batch_id", "source_file", "ingested_at")
    )

    def handle(micro_batch: DataFrame, batch_number: int) -> None:
        if micro_batch.isEmpty():
            return
        write_micro_batch(micro_batch, bronze_path, app_id=app_id, batch_number=batch_number, run_log=run_log)
        if run_log is not None:
            run_log.emit("bronze_micro_batch", batch_number=batch_number, rows=micro_batch.count())

    writer = stamped.writeStream.foreachBatch(handle).option("checkpointLocation", checkpoint_dir)
    trigger = {"availableNow": True} if once else {"processingTime": f"{trigger_seconds} seconds"}
    query = writer.trigger(**trigger).start()
    if once:
        query.awaitTermination()
    return query


def stream_silver(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    accounts_csv: str,
    contract_path: str,
    registry_path: str,
    salt: str,
    *,
    checkpoint_dir: str,
    once: bool = False,
    max_files_per_trigger: int = 1,
    trigger_seconds: float = 2.0,
    dedup_lookback_days: int | None = None,
    run_log=None,
):
    """Process Bronze into Silver as batches land, instead of looping over them.

    **The stream carries notification, not data**, and that is the design
    decision worth understanding. Every other streaming stage here transforms
    the micro-batch it is handed. This one reduces the micro-batch to the set of
    `batch_id`s it touched and then processes each of those *whole*, re-reading
    it from Bronze.

    That looks like throwing away the streaming abstraction, and in a sense it
    is. The reason is that Silver has two things scoped to a batch rather than
    to a row:

    * the first-seen dedup window, `row_number()` over `txn_id` within a batch;
    * the write, `replaceWhere batch_id = ...`, which rebuilds a partition.

    A micro-batch is an arbitrary slice of rows. Transform one directly and the
    dedup window narrows to that slice — a day's rows split across two
    micro-batches would be deduped within each half, and a replay spanning the
    split would sail through. That is precisely the defect the bounded lookback
    exists to remove, and reintroducing it one level down inside the machinery
    built to prevent it would be a bad trade. `replaceWhere` fails the same way:
    given a partial batch it deletes the rows that have not arrived yet.

    So the unit of correctness stays the batch. This is not a workaround; it is
    the same shape as a sensor that waits for a partition to be ready and then
    runs a batch job over it, and it is how a great deal of production
    "streaming" actually works.

    The cost is real and is worth stating rather than hiding: a batch whose rows
    arrive across several micro-batches is processed more than once. Because
    each pass rebuilds the partition from Bronze rather than appending to it,
    repeats converge on the right answer instead of accumulating duplicates —
    but they are still repeated work, and a feed that trickles badly would want
    a completeness signal (a manifest, a close-of-day marker) rather than this.
    """
    from pipeline.silver import DEDUP_LOOKBACK_DAYS, process_batch

    lookback = DEDUP_LOOKBACK_DAYS if dedup_lookback_days is None else dedup_lookback_days

    stream = (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", max_files_per_trigger)
        .load(bronze_path)
        .select("batch_id")
    )

    def handle(micro_batch: DataFrame, batch_number: int) -> None:
        # Ascending only so logs read in order. The result does not depend on
        # it: `previously_seen` keys off `batch_id <` rather than off what
        # Silver happens to contain, so any processing order gives the same
        # answer — which is the property that makes reprocessing safe.
        batch_ids = sorted({row["batch_id"] for row in micro_batch.select("batch_id").distinct().collect()})
        for batch_id in batch_ids:
            process_batch(
                spark,
                batch_id=batch_id,
                bronze_path=bronze_path,
                silver_path=silver_path,
                quarantine_path=quarantine_path,
                accounts_csv=accounts_csv,
                contract_path=contract_path,
                registry_path=registry_path,
                salt=salt,
                run_log=run_log,
                dedup_lookback_days=lookback,
            )
        if run_log is not None:
            run_log.emit("silver_micro_batch", batch_number=batch_number, batches=batch_ids)

    writer = stream.writeStream.foreachBatch(handle).option("checkpointLocation", checkpoint_dir)
    trigger = {"availableNow": True} if once else {"processingTime": f"{trigger_seconds} seconds"}
    query = writer.trigger(**trigger).start()
    if once:
        query.awaitTermination()
    return query
