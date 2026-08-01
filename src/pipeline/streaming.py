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
have that problem — it only adds audit columns — but Silver's first-seen dedup
does, which is why Silver is not streamed here yet.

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
