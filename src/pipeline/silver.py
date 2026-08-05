"""Silver: quality gates, quarantine, typed casting, and PII masking.

Every row from a Bronze batch lands in exactly one of two places:

- **Silver** — passed all checks; typed per the contract; PII masked per the
  registry (config/pii_registry.yaml).
- **Quarantine** — failed one or more checks; kept as *raw strings* exactly as
  Bronze holds them (the bad value is evidence), with a `failure_reason`
  column joining every failed check with ";".

One named check exists per corruption type the generator injects, so the
quarantine can be verified exactly against ground_truth/corruptions.csv.
QUARANTINE_REASONS below is that list — it drives both the check evaluation
order and the generated data dictionary, so the vocabulary cannot drift.
"""

from __future__ import annotations

import operator
import os
from datetime import date, timedelta
from functools import reduce

import yaml
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline.bronze import AUDIT_COLUMNS, load_contract
from pipeline.lineage import stamp

BALANCE_TOLERANCE = 0.02  # ledger stamps round to 2dp; genuine breaks are >= 50

# How many earlier days of Bronze the duplicate check compares against.
#
# `process_batch` handles one batch_id, so on its own it can only see replays
# that shared a file with the row they copy. That was the entire dedup for a
# long time, and it looked correct because the generator could not produce a
# replay that crossed a file boundary. It can now, and five of six escaped.
#
# The window is bounded rather than unbounded, and the bound is the interesting
# part. Measured over 90 stress batches, per-batch cost against no check at all:
#
#     bounded, 7 days     +9%
#     unbounded          +31%
#
# and that 31% is the *best* it will ever look. An unbounded check re-reads more
# of Bronze every day the feed runs — at 90 batches it averages 45 partitions
# per batch, at a year it averages 182 — while the thing it looks for stays the
# same size. The bounded one reads 7 forever.
#
# Seven days is not derived from a measured replay distribution, because there
# isn't one: an upstream retry is an operational event, not a random variable.
# It comfortably covers the retry-a-day-later case. It does NOT cover the
# duplicate that actually hurts in production — somebody re-runs last month's
# extract and thirty days of rows arrive again — and no practical window would.
#
# That is why the bound is safe to keep: `reconciliation.duplicates_ok` checks
# the *whole* of Silver for repeated txn_ids once per run, so anything this
# window misses is reported rather than silently accepted. Bounded-and-loud
# beats unbounded-and-expensive; bounded-and-silent would be worse than either.
DEDUP_LOOKBACK_DAYS = 7

# The quarantine vocabulary: reason name -> plain-language meaning. Order here
# is the order checks are evaluated and joined into `failure_reason`.
QUARANTINE_REASONS: dict[str, str] = {
    "required_null": "a field the contract requires is null",
    "cast:amount": "amount is present but not castable to double",
    "cast:event_ts": "event_ts is present but not parseable as a timestamp",
    "nonpositive_amount": "amount is zero or negative",
    "future_timestamp": "event date is after the batch's processing date",
    "unknown_account": "an account id is absent from the accounts dimension",
    "balance_break": "before/after balances do not tie out with the amount",
    "duplicate_txn": (
        "txn_id already seen, in this batch or in the previous "
        f"{DEDUP_LOOKBACK_DAYS} days; the first row is kept and replays rejected"
    ),
}


def resolve_salt() -> str:
    salt = os.environ.get("AML_MASKING_SALT")
    if not salt:
        raise RuntimeError(
            "AML_MASKING_SALT is not set. PII masking needs a crypto-grade salt "
            "from the environment — generate one with: python -c "
            '"import secrets; print(secrets.token_hex(32))"'
        )
    return salt


def _typed(name: str, contract_type: str):
    col = F.col(name)
    if contract_type == "timestamp":
        return F.to_timestamp(col)
    if contract_type == "double":
        return col.cast("double")
    return col


def _required_null(contract: list[dict]) -> Column:
    """Build the `required_null` check from the contract's own nullability.

    Deriving it here is what makes `"nullable": false` load-bearing rather than
    decorative: a column declared required is enforced the moment it is
    declared, and the generated data dictionary describes a rule that actually
    runs. `required_unless` covers the two columns the transaction model makes
    conditional — a CASH_IN has no origin, a CASH_OUT has no destination.
    """
    conditions = []
    for column in contract:
        missing = F.col(column["name"]).isNull()
        exemption = column.get("required_unless")
        if not column["nullable"]:
            conditions.append(missing)
        elif exemption:
            conditions.append(missing & (F.col(exemption["column"]) != exemption["equals"]))
    if not conditions:
        return F.lit(False)
    return reduce(operator.or_, conditions)


def previously_seen(
    spark: SparkSession, bronze_path: str, batch_id: str, lookback_days: int
) -> DataFrame | None:
    """`txn_id`s that arrived in the days *before* this batch. None disables it.

    Read from **Bronze**, not from Silver or quarantine, and the distinction is
    load-bearing. `process_batch` overwrites its own partition, so it can be
    re-run — after a failure, or to pick up a contract change. If the seen-set
    came from this function's own output, the second run would find the first
    run's rows and quarantine transactions it had already accepted. Bronze is
    the record of what *arrived*, which does not change when Silver is rebuilt,
    so the answer depends on the input rather than on the run history.

    Both bounds compare the partition column as a plain string. `batch_id` is
    `YYYY-MM-DD`, where lexical order is chronological order, so this prunes to
    at most `lookback_days` partitions instead of reading the table and
    filtering — visible in the plan as a partition filter rather than a scan.
    """
    if lookback_days <= 0:
        return None
    floor = (date.fromisoformat(batch_id) - timedelta(days=lookback_days)).isoformat()
    return (
        spark.read.format("delta")
        .load(bronze_path)
        .where((F.col("batch_id") >= F.lit(floor)) & (F.col("batch_id") < F.lit(batch_id)))
        .select("txn_id")
        .distinct()
    )


def _failure_reasons(
    df: DataFrame,
    contract: list[dict],
    known_accounts: DataFrame,
    seen_before: DataFrame | None = None,
) -> DataFrame:
    """Return df with a `_reasons` array column; empty array means clean."""
    amount = F.col("amount").cast("double")
    event_ts = F.to_timestamp(F.col("event_ts"))

    df = (
        df.join(
            F.broadcast(
                known_accounts.select(F.col("account_id").alias("orig_account")).withColumn(
                    "_orig_known", F.lit(True)
                )
            ),
            "orig_account",
            "left",
        )
        .join(
            F.broadcast(
                known_accounts.select(F.col("account_id").alias("dest_account")).withColumn(
                    "_dest_known", F.lit(True)
                )
            ),
            "dest_account",
            "left",
        )
        .withColumn("_rn", F.row_number().over(Window.partitionBy("txn_id").orderBy(F.col("source_file"))))
    )

    # `_rn` catches replays inside this batch; `_seen_before` catches the ones
    # that arrived in an earlier file. Not broadcast on purpose: the seen-set
    # grows with the lookback and the feed, unlike the accounts dimension above,
    # so let the planner pick the join rather than pinning a choice that only
    # holds at test scale.
    if seen_before is None:
        df = df.withColumn("_seen_before", F.lit(None).cast("boolean"))
    else:
        df = df.join(seen_before.withColumn("_seen_before", F.lit(True)), "txn_id", "left")

    def tie_out(before: str, after: str, sign: int):
        return (
            F.col(before).isNotNull()
            & F.col(after).isNotNull()
            & amount.isNotNull()
            & (
                F.abs(F.col(before).cast("double") + sign * amount - F.col(after).cast("double"))
                > BALANCE_TOLERANCE
            )
        )

    checks = {
        "required_null": _required_null(contract),
        "cast:amount": F.col("amount").isNotNull() & amount.isNull(),
        "cast:event_ts": F.col("event_ts").isNotNull() & event_ts.isNull(),
        "nonpositive_amount": amount.isNotNull() & (amount <= 0),
        "future_timestamp": event_ts.isNotNull() & (F.to_date(event_ts) > F.to_date("batch_id")),
        "unknown_account": (F.col("orig_account").isNotNull() & F.col("_orig_known").isNull())
        | (F.col("dest_account").isNotNull() & F.col("_dest_known").isNull()),
        "balance_break": tie_out("orig_balance_before", "orig_balance_after", -1)
        | tie_out("dest_balance_before", "dest_balance_after", +1),
        "duplicate_txn": (F.col("_rn") > 1) | F.col("_seen_before").isNotNull(),
    }

    # Indexing by QUARANTINE_REASONS (not by `checks`) makes the documented
    # vocabulary authoritative: a check with no documented reason is a KeyError.
    reasons = F.array_compact(F.array(*[F.when(checks[name], F.lit(name)) for name in QUARANTINE_REASONS]))
    return df.withColumn("_reasons", reasons).drop("_orig_known", "_dest_known", "_rn", "_seen_before")


def _mask(df: DataFrame, registry_path: str, salt: str, table: str = "transactions") -> DataFrame:
    """Replace each registered column with its salted hash, per the PII registry."""
    with open(registry_path) as f:
        registry = yaml.safe_load(f)
    for rule in registry["tables"][table].get("masked_columns", []):
        df = df.withColumn(rule["output"], F.sha2(F.concat(F.lit(salt), F.col(rule["column"])), 256)).drop(
            rule["column"]
        )
    return df


def process_batch(
    spark: SparkSession,
    batch_id: str,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    accounts_csv: str,
    contract_path: str,
    registry_path: str,
    salt: str,
    run_log=None,
    dedup_lookback_days: int = DEDUP_LOOKBACK_DAYS,
) -> dict:
    contract = load_contract(contract_path)
    known_accounts = spark.read.option("header", True).csv(accounts_csv).select("account_id")

    bronze = spark.read.format("delta").load(bronze_path).where(F.col("batch_id") == batch_id)
    seen_before = previously_seen(spark, bronze_path, batch_id, dedup_lookback_days)
    flagged = _failure_reasons(bronze, contract, known_accounts, seen_before).cache()

    raw_columns = [c["name"] for c in contract] + list(AUDIT_COLUMNS)
    quarantine = (
        flagged.where(F.size("_reasons") > 0)
        .withColumn("failure_reason", F.array_join("_reasons", ";"))
        .select(*raw_columns, "failure_reason")
    )
    silver = flagged.where(F.size("_reasons") == 0).select(
        *[_typed(c["name"], c["type"]).alias(c["name"]) for c in contract], *AUDIT_COLUMNS
    )
    silver = _mask(silver, registry_path, salt)

    stats = {
        "batch_id": batch_id,
        "rows_in": bronze.count(),
        "rows_quarantined": quarantine.count(),
        "reasons": {
            row["reason"]: row["count"]
            for row in flagged.where(F.size("_reasons") > 0)
            .select(F.explode("_reasons").alias("reason"))
            .groupBy("reason")
            .count()
            .collect()
        },
    }
    stats["rows_silver"] = stats["rows_in"] - stats["rows_quarantined"]

    for df, path in ((silver, silver_path), (quarantine, quarantine_path)):
        writer = (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"batch_id = '{batch_id}'")
            .partitionBy("batch_id")
        )
        # No source_file: Silver's input is the Bronze table at this batch, not a
        # file. ops.lineage documents the column as "null past Bronze", and the
        # trace still resolves through batch_id. Stamping it here would also cost
        # an extra Spark action per batch just to read a value back out.
        stamp(writer, run_log, "silver_split", batch_id=batch_id).save(path)
    flagged.unpersist()

    if run_log is not None:
        run_log.emit("silver_batch_processed", **stats)
    return stats


def process_all(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    accounts_csv: str,
    contract_path: str,
    registry_path: str,
    salt: str,
    run_log=None,
    dedup_lookback_days: int = DEDUP_LOOKBACK_DAYS,
) -> list[dict]:
    batch_ids = [
        row["batch_id"]
        for row in spark.read.format("delta")
        .load(bronze_path)
        .select("batch_id")
        .distinct()
        .orderBy("batch_id")
        .collect()
    ]
    return [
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
            dedup_lookback_days=dedup_lookback_days,
        )
        for batch_id in batch_ids
    ]
