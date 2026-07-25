"""Cross-layer reconciliation: prove nothing was lost or altered in transit.

Per batch, two identities must hold:

- rows:    bronze = silver + quarantine       (quarantine-don't-drop makes
                                               this checkable at all)
- amounts: sum(bronze) = sum(silver) + sum(quarantine), within float
           tolerance — the classic control-total proof that values weren't
           mutated between layers, only routed.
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


def reconcile(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    report_path: str,
    run_log=None,
) -> list[dict]:
    raw_amount = F.col("amount").cast("double")
    bronze = _per_batch(spark.read.format("delta").load(bronze_path), "bronze", raw_amount)
    silver = _per_batch(spark.read.format("delta").load(silver_path), "silver", F.col("amount"))
    quarantine = _per_batch(spark.read.format("delta").load(quarantine_path), "quarantine", raw_amount)

    report = (
        bronze.join(silver, "batch_id", "full_outer")
        .join(quarantine, "batch_id", "full_outer")
        .na.fill(0)
        .withColumn("rows_ok", F.col("bronze_rows") == F.col("silver_rows") + F.col("quarantine_rows"))
        .withColumn(
            "amounts_ok",
            F.abs(F.col("bronze_amount") - F.col("silver_amount") - F.col("quarantine_amount"))
            <= AMOUNT_TOLERANCE,
        )
        .orderBy("batch_id")
    )
    writer = report.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    stamp(writer, run_log, "reconciliation").save(report_path)

    rows = [row.asDict() for row in report.collect()]
    if run_log is not None:
        run_log.emit(
            "reconciliation_completed",
            batches=len(rows),
            all_ok=all(r["rows_ok"] and r["amounts_ok"] for r in rows),
        )
    return rows
