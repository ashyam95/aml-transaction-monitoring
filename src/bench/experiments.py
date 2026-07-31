"""The four things worth measuring, each as a pair of variants.

Every experiment runs the same logical work two ways and reports what Spark's
event log says it cost. Pairs, not absolutes: "the shuffle join moved 214 MB
across the network and the broadcast join moved none" survives being run on
different hardware, where "the join took 4.1s" does not.

What is measured is the join and the expression the pipeline actually uses —
`silver._failure_reasons` joins transactions to accounts on `orig_account`,
`detection.rule_layering` self-joins Silver on `account`, `silver._mask` hashes
with `sha2`. The variants here are reconstructed rather than toggled inside the
pipeline, because a production module should not carry a switch that exists
only so a benchmark can flip it. The doc says so explicitly.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


@dataclass
class Variant:
    """One arm of an experiment: what it was, what it cost.

    `input_records` rather than an output row count: the measured action is a
    `noop` write, which forces every column to be computed but reports no
    output metric. That the two arms compute the same rows is proven by tests,
    not re-asserted by the benchmark.
    """

    label: str
    wall_ms: int
    input_records: int
    shuffle_read_bytes: int
    shuffle_write_bytes: int
    spill_bytes: int
    max_skew_ratio: float | None
    notes: str = ""


@dataclass
class Arm:
    """One configuration to measure: a label, the work, the knobs, the why."""

    label: str
    work: Callable[[SparkSession], DataFrame]
    config: dict[str, str] = field(default_factory=dict)
    notes: str = ""


@dataclass
class Experiment:
    name: str
    question: str
    arms: list[Arm] = field(default_factory=list)


def _with_salt(df: DataFrame, stable_column: str, buckets: int) -> DataFrame:
    """Assign each row a bucket derived from a column, never from `rand()`.

    A random salt is re-drawn when a task is retried, so a recomputed partition
    can land in a different bucket than the one its peers joined against —
    silently dropping or duplicating rows on exactly the failure path nobody
    tests. `crc32` of a stable identifier keeps a retry in the same bucket.
    """
    return df.withColumn("_salt", F.pmod(F.crc32(F.col(stable_column).cast("string")), F.lit(buckets)))


def salted_join(
    left: DataFrame, right: DataFrame, key: str, left_stable_column: str, buckets: int
) -> DataFrame:
    """Equi-join that spreads one hot key across `buckets` partitions.

    The left side is bucketed; the right side is replicated into every bucket.
    Each left row therefore still meets every right row sharing its key — the
    result is row-for-row the plain join — but the work for a hot key is split
    across `buckets` tasks instead of landing on one.

    The cost is the replication: the right side is scanned `buckets` times. That
    is why this pays only when one key genuinely dominates, and why the
    measurement matters more than the technique.
    """
    left_salted = _with_salt(left, left_stable_column, buckets)
    right_salted = right.withColumn("_salt", F.explode(F.array(*[F.lit(i) for i in range(buckets)])))
    return left_salted.join(right_salted, [key, "_salt"]).drop("_salt")


# --------------------------------------------------------------------------
# The work each experiment measures. Each takes a session and returns the
# DataFrame whose computation is the thing being timed.
# --------------------------------------------------------------------------


def silver_path(lake: str) -> str:
    return f"{lake}/silver/transactions"


def _silver(spark, lake: str) -> DataFrame:
    return spark.read.format("delta").load(silver_path(lake))


def account_join(spark, lake: str, accounts_csv: str, *, broadcast: bool) -> DataFrame:
    """The referential-integrity join `silver._failure_reasons` performs.

    Transactions are joined to the account dimension to decide whether each
    `orig_account` exists. One side is 2.9M rows, the other 10k — the textbook
    broadcast candidate, and the pipeline hints it as one.
    """
    txns = _silver(spark, lake)
    accounts = (
        spark.read.option("header", True)
        .csv(accounts_csv)
        .select(F.col("account_id").alias("orig_account"))
        .withColumn("_known", F.lit(True))
    )
    right = F.broadcast(accounts) if broadcast else accounts
    return txns.join(right, "orig_account", "left")


def layering_join(spark, lake: str, *, salt_buckets: int = 0) -> DataFrame:
    """The self-join at the heart of R2, where merchant skew lands.

    Arrivals and departures are both derived from Silver and joined on the
    account, so a merchant with thousands of both produces a partition
    thousands of times larger than a casual user's.
    """
    big = _silver(spark, lake).where(F.col("amount") >= 10000)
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
        F.col("event_ts").alias("out_ts"),
        F.col("amount").alias("out_amount"),
        F.col("txn_id").alias("out_txn"),
    )
    joined = (
        salted_join(arrivals, departures, "account", "in_txn", salt_buckets)
        if salt_buckets
        else arrivals.join(departures, "account")
    )
    return joined.where(
        (F.col("out_ts") > F.col("in_ts"))
        & (F.unix_timestamp("out_ts") - F.unix_timestamp("in_ts") <= 3600)
        & (F.col("out_amount") >= 0.85 * F.col("in_amount"))
    )


def type_aggregation(spark, lake: str, *, salt_buckets: int = 0) -> DataFrame:
    """Aggregate by `txn_type`, where this dataset's only real hot key lives.

    Skew is about one key holding a large *share of the data*, and account
    keys here do not: 10,000 accounts over 2.9M rows leaves the biggest at
    ~0.05%, which is why R2's join never needed salting. `txn_type` is the
    opposite — PAYMENT is 78.65% of Silver, so hashing it to a partition puts
    four fifths of the work on one task while the rest idle.

    Salting a `groupBy` cannot replicate a small side, because there isn't
    one. It aggregates per (key, salt) and folds the partials together
    afterwards: the hot key becomes `salt_buckets` medium ones, and the second
    pass is tiny because it runs over one row per (key, salt).
    """
    df = _silver(spark, lake)
    if not salt_buckets:
        return df.groupBy("txn_type").agg(F.count("*").alias("n"), F.sum("amount").alias("total"))

    partials = (
        _with_salt(df, "txn_id", salt_buckets)
        .groupBy("txn_type", "_salt")
        .agg(F.count("*").alias("n"), F.sum("amount").alias("total"))
    )
    return partials.groupBy("txn_type").agg(F.sum("n").alias("n"), F.sum("total").alias("total"))


def type_join(spark, lake: str, *, salt_buckets: int = 0) -> DataFrame:
    """Join 2.9M rows to a category dimension on the hot key, without aggregating.

    This is where salting finally has something to do. `groupBy` is immune to a
    hot key because Spark combines map-side first, so only one pre-aggregated
    row per key per partition ever crosses the network. A join has nothing to
    combine: every one of PAYMENT's 2.2M rows has to travel to whichever task
    owns that key.

    Broadcast is disabled by the caller, which is what makes this a sort-merge
    join. On a five-row dimension that is artificial; the *shape* — a large
    table joined on a low-cardinality, unevenly distributed key — is not, and
    is what a fact-to-fact join on a status or category column looks like.
    """
    txns = _silver(spark, lake)
    labels = spark.createDataFrame(
        [("PAYMENT", "retail"), ("CASH_OUT", "cash"), ("DEBIT", "retail"), ("TRANSFER", "wire")],
        "txn_type string, family string",
    )
    if salt_buckets:
        return salted_join(txns, labels, "txn_type", "txn_id", salt_buckets)
    return txns.join(labels, "txn_type")


def batch_read(
    spark, batches_dir: str, contract_names: list[str], columns: list[str] | None = None
) -> DataFrame:
    """Read every batch file in a directory the way Bronze does.

    The Delta write that follows ingest is identical whatever the source
    format, so the only thing worth timing is getting the rows off disk. CSV
    has to parse every byte of every field as text; parquet reads a columnar,
    dictionary-encoded, compressed file whose schema it already knows.

    Both sides carry the same string columns, so this measures the container
    and nothing else.
    """
    from pathlib import Path

    from pyspark.sql.types import StringType, StructField, StructType

    from pipeline.bronze import find_batches

    batches = find_batches(batches_dir)
    if not batches:
        raise SystemExit(f"no batch files in {batches_dir}")
    paths = [str(p) for p in batches]

    wanted = columns or contract_names
    if Path(paths[0]).suffix == ".parquet":
        # Only the requested column chunks are read off disk — the whole point
        # of a columnar format, and invisible when you ask for everything.
        return spark.read.parquet(*paths).select(*[F.col(name).cast("string").alias(name) for name in wanted])
    # CSV has no such option: every line must be parsed in full to find the
    # commas, even for one column. Projection happens after that work.
    schema = StructType([StructField(name, StringType(), True) for name in contract_names])
    return spark.read.option("header", True).schema(schema).csv(paths).select(*wanted)


def partition_scan(spark, lake: str, batch_id: str | None) -> DataFrame:
    """Silver is partitioned by `batch_id`; pruning is the whole reason why.

    `batch_id is None` reads every partition — the same aggregate a rule would
    compute over all history — while a value reads one day's directory.
    """
    df = _silver(spark, lake)
    if batch_id is not None:
        df = df.where(F.col("batch_id") == batch_id)
    return df.groupBy("txn_type").agg(F.count("*").alias("n"), F.sum("amount").alias("total"))


def masking(spark, lake: str, salt: str, *, native: bool) -> DataFrame:
    """`silver._mask` hashes identifiers with `sha2`. The alternative is a UDF.

    Same hash, same salt, same output — the only difference is whether the
    bytes cross into a Python worker and back for every row.
    """
    df = _silver(spark, lake).select("txn_id", "orig_account")
    if native:
        return df.withColumn("hashed", F.sha2(F.concat(F.lit(salt), F.col("orig_account")), 256))

    import hashlib

    from pyspark.sql.types import StringType

    @F.udf(StringType())
    def sha256_udf(value):
        if value is None:
            return None
        return hashlib.sha256((salt + value).encode()).hexdigest()

    return df.withColumn("hashed", sha256_udf(F.col("orig_account")))
