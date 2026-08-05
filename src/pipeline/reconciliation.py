"""Cross-layer reconciliation: prove nothing was lost or altered in transit.

Per batch, three identities must hold:

- rows:    bronze = silver + quarantine       (quarantine-don't-drop makes
                                               this checkable at all)
- amounts: sum(bronze) = sum(silver) + sum(quarantine), within float
           tolerance — the classic control-total proof that values weren't
           mutated between layers, only routed.
- unique:  no `txn_id` appears twice in Silver.

The third one exists because the first two are blind to a whole class of
failure, and were blind to a real one for months. A control total proves rows
were routed rather than altered — it says nothing about which side of the split
they were routed *to*. One transaction accepted twice and one accepted with its
replay rejected produce identical row counts and identical sums. Silver's dedup
was scoped to a single batch file for a long time, duplicates were sailing into
the trusted layer, and both totals balanced perfectly the entire time.

So the uniqueness check is not a nicety. Silver's dedup lookback is bounded
(`silver.DEDUP_LOOKBACK_DAYS`), which is a defensible cost decision — an
unbounded check costs 31% of Silver's runtime against 9% for a bounded one, and
that gap widens with every day of history. What is *not* defensible is the
miss being silent. This is the backstop: one aggregation over one column, run
once per pipeline run rather than once per batch, which is where a whole-table
question is affordable.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.lineage import stamp

AMOUNT_TOLERANCE = 0.01


def _per_batch(df: DataFrame, prefix: str, amount_expr) -> DataFrame:
    return df.groupBy("batch_id").agg(
        F.count("*").alias(f"{prefix}_rows"),
        F.round(F.coalesce(F.sum(amount_expr), F.lit(0.0)), 2).alias(f"{prefix}_amount"),
    )


def _duplicate_rows(silver: DataFrame) -> DataFrame:
    """Per batch, how many Silver rows share a `txn_id` with another Silver row.

    Both copies are counted, not one. Once dedup has failed there is no
    principled way to call either row the legitimate one — the whole point of
    first-seen-wins is that it was decided upstream, and if it did not happen
    here then what Silver holds is two rows of unknown provenance.

    Attributed to the batch each row arrived in, so a replay that crossed a file
    boundary shows up against both days rather than being smeared across the
    report.
    """
    repeated = silver.groupBy("txn_id").count().where(F.col("count") > 1).select("txn_id")
    return (
        silver.join(repeated, "txn_id").groupBy("batch_id").agg(F.count("*").alias("silver_duplicate_rows"))
    )


def reconcile(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    report_path: str,
    run_log=None,
) -> list[dict]:
    raw_amount = F.col("amount").cast("double")
    silver_frame = spark.read.format("delta").load(silver_path)
    bronze = _per_batch(spark.read.format("delta").load(bronze_path), "bronze", raw_amount)
    silver = _per_batch(silver_frame, "silver", F.col("amount"))
    quarantine = _per_batch(spark.read.format("delta").load(quarantine_path), "quarantine", raw_amount)

    report = (
        bronze.join(silver, "batch_id", "full_outer")
        .join(quarantine, "batch_id", "full_outer")
        .join(_duplicate_rows(silver_frame), "batch_id", "full_outer")
        .na.fill(0)
        .withColumn("rows_ok", F.col("bronze_rows") == F.col("silver_rows") + F.col("quarantine_rows"))
        .withColumn(
            "amounts_ok",
            F.abs(F.col("bronze_amount") - F.col("silver_amount") - F.col("quarantine_amount"))
            <= AMOUNT_TOLERANCE,
        )
        .withColumn("duplicates_ok", F.col("silver_duplicate_rows") == 0)
        .orderBy("batch_id")
    )
    writer = report.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    stamp(writer, run_log, "reconciliation").save(report_path)

    rows = [row.asDict() for row in report.collect()]
    if run_log is not None:
        run_log.emit(
            "reconciliation_completed",
            batches=len(rows),
            all_ok=all(r["rows_ok"] and r["amounts_ok"] and r["duplicates_ok"] for r in rows),
            silver_duplicate_rows=sum(r["silver_duplicate_rows"] for r in rows),
        )
    return rows
