"""Daily activity counts, the aggregate R3 reasons over.

Materialising this is what makes a streaming velocity rule possible at all.
R3 needs two things: how many transactions an account had *today*, and what
its trailing 30-day average looks like. Only the first can stream — thirty days
of per-account state, ranged over prior days, is not a windowed aggregation and
would not become one by trying harder. So the stream computes today's counts
into a table, and the baseline is read back out of the same table tomorrow.

That split is the realistic production shape rather than a compromise, and it
is worth recognising: *the streaming job's output is the batch job's input.*

The interesting column is `day`, which comes from `event_ts` — when the
transaction happened, not when it arrived. Batch never had to care, because by
the time it runs everything has landed. A stream has to decide when a day is
finished, and anything arriving after that is simply not counted. That decision
is the watermark, and it is the one knob here that changes results rather than
performance.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.detection import account_activity, daily_activity
from pipeline.lineage import stamp

# How long to wait, in event time, before declaring a day's count final.
#
# Measured on this feed at `late_arrival: {rate: 0.15, max_delay_days: 4}`:
# p50=0d, p95=2d, p99=3d. But the number here is not the p99 directly, and the
# reason is a genuine trap. Spark's watermark is
#
#     max event time seen so far  -  delay
#
# not "the day boundary minus delay". While a file for day D+k is being read,
# the max event time seen is near the *end* of day D+k, so a row from the start
# of day D is compared against a watermark roughly k days back from there. To
# retain rows up to k days late, the delay has to exceed k by about a day.
#
# Hence 4 to cover a 3-day p99. Anyone tuning this from a lateness histogram
# alone will be off by one and will lose rows they believed they had budgeted
# for — the kind of mistake that shows up as a quiet recall drop, not an error.
#
# Measured rather than reasoned: with this at 4, rows up to 3 days late are all
# retained and rows 4+ days late are all dropped, exactly on the boundary above
# (`tests/pipeline/test_streaming_aggregates.py`).
#
# There is a second consequence, and it caught this module out. Append mode
# holds a window until the watermark passes its *end*, and the watermark only
# moves when new data arrives — so a query that stops never publishes its most
# recent `WATERMARK_DAYS + 1` days. On 8 days of input the stream emitted 3.
# Nothing was lost; those windows are *pending*, and a live feed resolves them
# tomorrow. A bounded run never does, which is the concrete reason
# `write_daily_activity` is not optional scaffolding but the other half of the
# design.
WATERMARK_DAYS = 4


def write_daily_activity(spark: SparkSession, silver_path: str, out_path: str, run_log=None) -> None:
    """Batch: the whole of Silver, counted. No watermark, because none is needed.

    This is the reference the streaming version is measured against, and the
    fallback the hybrid leans on — a nightly pass has every row by definition,
    including the ones a watermark let go.
    """
    frame = daily_activity(spark.read.format("delta").load(silver_path))
    writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    stamp(writer, run_log, "daily_activity").save(out_path)


def stream_daily_activity(
    spark: SparkSession,
    silver_path: str,
    out_path: str,
    *,
    checkpoint_dir: str,
    watermark_days: int = WATERMARK_DAYS,
    once: bool = False,
    trigger_seconds: float = 2.0,
    max_files_per_trigger: int = 1,
    run_log=None,
):
    """Stream: the same counts, computed without being able to look ahead.

    Three choices here decide what the output means.

    **`withWatermark` on `event_ts`** tells Spark how long a window stays open.
    Without it a streaming aggregation must keep every window forever — state
    grows without bound, and the query eventually dies rather than degrading.

    **A one-day tumbling window** rather than `groupBy(to_date(...))`. They
    compute the same thing on bounded data, but only the window form carries the
    event-time semantics Spark needs to know when a group is finished and can be
    emitted and evicted.

    **Append output mode**, which is the compliance-shaped choice. Append emits
    a window exactly once, after the watermark has passed its end, so a count is
    published only when it is final. `update` would publish running totals and
    revise them, which is cheaper and earlier and produces alerts that get
    retracted — and a retracted suspicious-activity alert is worse than a late
    one.

    The cost of append is larger than "some latency", and is worth being blunt
    about: **when this query stops, the most recent `watermark_days + 1` days
    have not been published and never will be.** The watermark advances on
    incoming data, and a stopped query has none. Those windows are pending, not
    lost — a live feed emits them tomorrow. A scheduled `once=True` run does
    not, and its tail is covered by `write_daily_activity` instead. That is the
    hybrid, and this is the mechanism that forces it rather than a preference.
    """
    stream = (
        spark.readStream.format("delta").option("maxFilesPerTrigger", max_files_per_trigger).load(silver_path)
    )
    windowed = (
        account_activity(stream)
        .withWatermark("event_ts", f"{watermark_days} days")
        .groupBy(F.window("event_ts", "1 day"), "account")
        .agg(
            F.count("*").alias("daily_count"),
            F.min("event_ts").alias("first_ts"),
            F.max("event_ts").alias("last_ts"),
        )
        .select(
            "account",
            F.to_date(F.col("window.start")).alias("day"),
            "daily_count",
            "first_ts",
            "last_ts",
        )
    )

    def handle(micro_batch: DataFrame, batch_number: int) -> None:
        if micro_batch.isEmpty():
            return
        # Append mode has already guaranteed each window is emitted once and
        # only once, so this is a plain append — but a retried micro-batch would
        # still repeat it, hence the same txnAppId/txnVersion guard Bronze uses.
        writer = (
            micro_batch.write.format("delta")
            .mode("append")
            .option("txnAppId", "aml-daily-activity")
            .option("txnVersion", batch_number)
        )
        stamp(writer, run_log, "daily_activity_stream", batch_id=str(batch_number)).save(out_path)

    writer = (
        windowed.writeStream.outputMode("append")
        .foreachBatch(handle)
        .option("checkpointLocation", checkpoint_dir)
    )
    trigger = {"availableNow": True} if once else {"processingTime": f"{trigger_seconds} seconds"}
    query = writer.trigger(**trigger).start()
    if once:
        query.awaitTermination()
    return query
