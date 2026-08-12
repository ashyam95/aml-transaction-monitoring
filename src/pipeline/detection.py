"""Gold: the four AML detection rules producing SAR candidates.

Each rule is a pure function Silver -> candidates(account_id, window_start,
window_end, evidence). Rules read thresholds from config/detection.yaml,
whose knobs deliberately mirror the datagen scenario knobs (an agreement
test keeps the shared reporting_threshold in sync).

Matches are grouped into *episodes* before becoming alerts: an account that
matches the same rule twice, far enough apart to be two patterns, raises two
candidates rather than one whose window spans both. See `_episodes`.

Detection runs over the whole Silver table and overwrites the SAR
candidates table — re-running is idempotent by construction.
"""

from __future__ import annotations

import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline.lineage import stamp

# Schema of the SAR candidates table: column -> meaning. run_detection()
# selects in this order, so the constant is load-bearing and the generated
# data dictionary describes the table that is actually written.
SAR_COLUMNS: dict[str, str] = {
    "account_id": "account the alert is raised against",
    "window_start": "earliest event timestamp in the matched pattern",
    "window_end": "latest event timestamp in the matched pattern",
    "evidence": "JSON of the numbers that triggered the rule (keys vary by rule)",
    "rule_id": "which rule fired",
    "detected_at": "wall-clock time of the detection run that produced the row",
}


def load_detection_config(path: str) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def _episodes(df: DataFrame, account_col: str, position, gap) -> DataFrame:
    """Number each account's matched rows into episodes of one continuous pattern.

    Matches closer together than `gap` belong to the same episode; a larger
    interval starts a new one. Grouping by account alone would fold every match
    in history into a single alert whose window spans the lot — an investigator
    opening a structuring alert dated across three weeks cannot tell which
    deposits actually formed the pattern.

    `position` is a numeric column giving each row's place on the timeline, and
    `gap` is measured in the same unit: seconds for event timestamps, days for
    the per-day aggregates R3 works on.
    """
    ordered = Window.partitionBy(account_col).orderBy(position)
    previous = F.lag(position).over(ordered)
    starts_episode = (previous.isNull() | ((position - previous) > gap)).cast("int")
    running = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return df.withColumn("_episode", F.sum(starts_episode).over(running))


def _candidates(
    df: DataFrame,
    account_col: str,
    evidence: dict,
    start_col: str = "event_ts",
    end_col: str | None = None,
) -> DataFrame:
    """One alert per account per episode, windowed to that episode's rows."""
    return (
        df.groupBy(F.col(account_col).alias("account_id"), "_episode")
        .agg(
            F.min(start_col).alias("window_start"),
            F.max(end_col or start_col).alias("window_end"),
            F.to_json(F.struct(*[expr.alias(name) for name, expr in evidence.items()])).alias("evidence"),
        )
        .drop("_episode")
    )


def rule_structuring(silver: DataFrame, params: dict, threshold: float) -> DataFrame:
    """R1: >= min_txns cash deposits, each just under the reporting threshold,
    into one account inside a rolling window."""
    lo, hi = params["band"]
    window = (
        Window.partitionBy("dest_account")
        .orderBy(F.unix_timestamp("event_ts"))
        .rangeBetween(-params["window_hours"] * 3600, 0)
    )
    near_threshold = silver.where(
        (F.col("txn_type") == "CASH_IN")
        & F.col("dest_account").isNotNull()
        & (F.col("amount") >= lo * threshold)
        & (F.col("amount") < hi * threshold)
    )
    hits = (
        near_threshold.withColumn("_cnt", F.count("*").over(window))
        .withColumn("_sum", F.sum("amount").over(window))
        .where(F.col("_cnt") >= params["min_txns"])
    )
    # Deposits further apart than the rule's own window are a separate episode.
    hits = _episodes(hits, "dest_account", F.unix_timestamp("event_ts"), params["window_hours"] * 3600)
    return _candidates(
        hits, "dest_account", {"txn_count": F.max("_cnt"), "total_amount": F.round(F.max("_sum"), 2)}
    )


def rule_layering(silver: DataFrame, params: dict, threshold: float) -> DataFrame:
    """R2: an account receives funds and forwards nearly all of them within
    a short gap — the candidate is the pass-through account."""
    f_lo, f_hi = params["forward_fraction"]
    gap = params["max_gap_minutes"] * 60
    big = silver.where(F.col("amount") >= params["min_amount"])

    arrivals = big.where(F.col("dest_account").isNotNull()).select(
        F.col("dest_account").alias("account"),
        F.col("event_ts").alias("in_ts"),
        F.col("amount").alias("in_amount"),
        F.col("txn_id").alias("in_txn"),
    )
    departures = big.where(
        F.col("orig_account").isNotNull() & F.col("txn_type").isin("TRANSFER", "CASH_OUT")
    ).select(
        F.col("orig_account").alias("account"),
        F.col("event_ts").alias("event_ts"),
        F.col("amount").alias("out_amount"),
        F.col("txn_id").alias("out_txn"),
    )
    hops = arrivals.join(departures, "account").where(
        (F.col("event_ts") > F.col("in_ts"))
        & (F.unix_timestamp("event_ts") - F.unix_timestamp("in_ts") <= gap)
        & (F.col("out_amount") >= f_lo * F.col("in_amount"))
        & (F.col("out_amount") <= f_hi * F.col("in_amount"))
    )
    hops = _episodes(hops, "account", F.unix_timestamp("event_ts"), gap)
    return _candidates(
        hops,
        "account",
        {"hops": F.count("*"), "max_forwarded": F.round(F.max("out_amount"), 2)},
        # The pattern starts when the funds arrive, not when they leave.
        start_col="in_ts",
        end_col="event_ts",
    )


def account_activity(silver: DataFrame) -> DataFrame:
    """One row per account *touched* by a transaction, sender and recipient both.

    A transfer is activity on two accounts, so the frame is unioned with itself
    rather than keyed on one side. Split out from `rule_velocity` because the
    streaming path has to produce byte-identical input — if the two ever
    computed "activity" differently, comparing their alerts would be measuring
    the divergence rather than the watermark.
    """
    return (
        silver.where(F.col("orig_account").isNotNull())
        .select(F.col("orig_account").alias("account"), "event_ts")
        .unionByName(
            silver.where(F.col("dest_account").isNotNull()).select(
                F.col("dest_account").alias("account"), "event_ts"
            )
        )
    )


def daily_activity(silver: DataFrame) -> DataFrame:
    """Per account per **event-time** day: how many transactions, and when.

    `day` comes from `event_ts` — when it happened, not when it arrived. Batch
    never had to care, because by the time it runs everything has landed. A
    stream cannot look ahead, which is the entire reason watermarks exist and
    the reason this aggregate is worth materialising separately.
    """
    return (
        account_activity(silver)
        .withColumn("day", F.to_date("event_ts"))
        .groupBy("account", "day")
        .agg(
            F.count("*").alias("daily_count"),
            F.min("event_ts").alias("first_ts"),
            F.max("event_ts").alias("last_ts"),
        )
    )


def rule_velocity(silver: DataFrame, params: dict, threshold: float) -> DataFrame:
    """R3: daily transaction count far above the account's trailing baseline."""
    daily = daily_activity(silver)
    trailing = (
        Window.partitionBy("account")
        .orderBy(F.datediff("day", F.lit("1970-01-01")))
        .rangeBetween(-params["baseline_days"], -1)
    )
    # Baseline = true average over the days actually observed (capped at the
    # window), and accounts get a learning period before being judged at all.
    # Dividing by a fixed baseline_days would make every young account's
    # baseline near zero — flagging steady merchants on day one (cold start).
    first_day = F.min("day").over(Window.partitionBy("account"))
    scored = daily.withColumn("_history_days", F.datediff("day", first_day)).withColumn(
        "_baseline",
        F.coalesce(F.sum("daily_count").over(trailing), F.lit(0))
        / F.greatest(F.least(F.col("_history_days"), F.lit(params["baseline_days"])), F.lit(1)),
    )
    hits = scored.where(
        (F.col("_history_days") >= params["min_history_days"])
        & (F.col("daily_count") >= params["min_daily"])
        & (F.col("daily_count") > params["multiplier"] * F.col("_baseline"))
    )
    # Spike days run together into one alert; a quiet stretch starts a new one.
    hits = _episodes(hits, "account", F.datediff("day", F.lit("1970-01-01")), 1)
    return _candidates(
        hits,
        "account",
        {"daily_count": F.max("daily_count"), "baseline": F.round(F.max("_baseline"), 3)},
        start_col="first_ts",
        end_col="last_ts",
    )


def rule_draining(silver: DataFrame, params: dict, threshold: float) -> DataFrame:
    """R4: one transfer takes nearly the whole balance, then no meaningful
    outbound activity follows (dormancy, judged on what data exists so far)."""
    outbound = silver.where(
        F.col("orig_account").isNotNull()
        & F.col("amount").isNotNull()
        & F.col("orig_balance_before").isNotNull()
    )
    dormancy_window = (
        Window.partitionBy("orig_account")
        .orderBy(F.unix_timestamp("event_ts"))
        .rangeBetween(1, params["dormancy_days"] * 24 * 3600)
    )
    meaningful = F.when(F.col("amount") >= params["noise_floor"], 1).otherwise(0)
    scored = outbound.withColumn(
        "_later_outbound", F.coalesce(F.sum(meaningful).over(dormancy_window), F.lit(0))
    )
    hits = scored.where(
        (F.col("txn_type") == "TRANSFER")
        & (F.col("amount") >= params["drain_fraction"] * F.col("orig_balance_before"))
        & (F.col("amount") >= params["min_drained_amount"])
        & (F.col("_later_outbound") == 0)
    )
    hits = _episodes(hits, "orig_account", F.unix_timestamp("event_ts"), params["dormancy_days"] * 86400)
    return _candidates(
        hits,
        "orig_account",
        {
            "drained_amount": F.round(F.max("amount"), 2),
            "balance_before": F.round(F.max("orig_balance_before"), 2),
        },
    )


RULES = {
    "R1_structuring": ("structuring", rule_structuring),
    "R2_layering": ("layering", rule_layering),
    "R3_velocity": ("velocity", rule_velocity),
    "R4_draining": ("draining", rule_draining),
}


def run_detection(
    spark: SparkSession,
    silver_path: str,
    sar_path: str,
    config_path: str,
    run_log=None,
) -> list[dict]:
    config = load_detection_config(config_path)
    threshold = float(config["reporting_threshold"])
    silver = spark.read.format("delta").load(silver_path)

    stats = []
    sar = None
    for rule_id, (config_key, rule_fn) in RULES.items():
        candidates = (
            rule_fn(silver, config["rules"][config_key], threshold)
            .withColumn("rule_id", F.lit(rule_id))
            .withColumn("detected_at", F.current_timestamp())
            .select(*SAR_COLUMNS)
        )
        sar = candidates if sar is None else sar.unionByName(candidates)
        rule_stats = {"rule_id": rule_id, "candidates": candidates.count()}
        stats.append(rule_stats)
        if run_log is not None:
            run_log.emit("rule_evaluated", **rule_stats)

    writer = sar.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    stamp(writer, run_log, "detection").save(sar_path)
    return stats
