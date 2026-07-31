"""CLI: python -m bench [lake_dir] [raw_dir] [out_json]

Runs every experiment, prints a markdown table, and writes the raw numbers to
JSON so `docs/performance.md` can be regenerated rather than remembered.

Needs a lake big enough for the answers to mean anything — the stress profile,
not the default 50k rows, where every arm of every comparison finishes in under
a second and measures startup overhead:

    make datagen CONFIG=config/datagen.stress.yaml
    PYTHONPATH=src python -m pipeline data/raw_stress data/lake_stress
    make bench
"""

from __future__ import annotations

import json
import os
import sys
from dataclasses import asdict
from pathlib import Path

from bench.experiments import (
    Arm,
    Experiment,
    account_join,
    batch_read,
    layering_join,
    masking,
    partition_scan,
    type_aggregation,
    type_join,
)
from bench.runner import run_variant

# Runtime AQE can rewrite a sort-merge join back into a broadcast one, which
# would make the "shuffle" arm secretly a broadcast arm. Both thresholds have
# to be off for the comparison to be the comparison.
FORCE_SHUFFLE = {
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
}
NO_AQE = {"spark.sql.adaptive.enabled": "false"}
WIDE = {"spark.sql.shuffle.partitions": "16"}
# A realistic narrow read: "which accounts moved how much".
PROJECTION = ["orig_account", "amount"]


def experiments(lake: str, raw: str, one_batch: str) -> list[Experiment]:
    from pipeline.bronze import load_contract

    accounts_csv = f"{raw}/accounts.csv"
    salt = "benchmark-salt"
    contract_names = [c["name"] for c in load_contract("config/schemas/bronze_transactions.json")]

    return [
        Experiment(
            name="broadcast-vs-shuffle",
            question="What does hinting the small side of a 2.9M x 10k join actually save?",
            arms=[
                Arm(
                    "broadcast (what Silver does)",
                    lambda s: account_join(s, lake, accounts_csv, broadcast=True),
                    notes="F.broadcast() on the account dimension",
                ),
                Arm(
                    "sort-merge (both thresholds off)",
                    lambda s: account_join(s, lake, accounts_csv, broadcast=False),
                    FORCE_SHUFFLE,
                    "auto-broadcast disabled at plan time and at runtime",
                ),
            ],
        ),
        Experiment(
            name="shuffle-partitions",
            question="session.py pins shuffle partitions at 4. What does that cost at 2.9M rows?",
            arms=[
                Arm(
                    f"{n} partitions",
                    lambda s: account_join(s, lake, accounts_csv, broadcast=False),
                    {**FORCE_SHUFFLE, **NO_AQE, "spark.sql.shuffle.partitions": str(n)},
                    f"the same sort-merge join, split {n} ways",
                )
                for n in (4, 16, 64, 200)
            ]
            + [
                Arm(
                    "4 partitions, AQE on",
                    lambda s: account_join(s, lake, accounts_csv, broadcast=False),
                    {**FORCE_SHUFFLE, "spark.sql.shuffle.partitions": "4"},
                    "does the adaptive engine rescue a bad setting?",
                )
            ],
        ),
        Experiment(
            name="hot-key-skew",
            question="PAYMENT is 78.65% of Silver. What does that cost, and does salting still pay?",
            arms=[
                Arm(
                    "plain groupBy, AQE off",
                    lambda s: type_aggregation(s, lake),
                    {**NO_AQE, **WIDE},
                    "one key, four fifths of the rows, one task",
                ),
                Arm(
                    "salted two-stage, AQE off",
                    lambda s: type_aggregation(s, lake, salt_buckets=16),
                    {**NO_AQE, **WIDE},
                    "aggregate per (key, salt), then fold the partials",
                ),
                Arm(
                    "plain groupBy, AQE on",
                    lambda s: type_aggregation(s, lake),
                    {**WIDE, "spark.sql.adaptive.enabled": "true"},
                    "Spark's adaptive engine, left to do it itself",
                ),
            ],
        ),
        Experiment(
            name="hot-key-in-a-join",
            question="Same hot key, but joined instead of aggregated. Now does salting pay?",
            arms=[
                Arm(
                    "plain sort-merge join",
                    lambda s: type_join(s, lake),
                    {**NO_AQE, **WIDE, **FORCE_SHUFFLE},
                    "PAYMENT's 2.2M rows all travel to one task",
                ),
                Arm(
                    "salted sort-merge join",
                    lambda s: type_join(s, lake, salt_buckets=16),
                    {**NO_AQE, **WIDE, **FORCE_SHUFFLE},
                    "the hot key spread over 16, dimension replicated 16x",
                ),
                Arm(
                    "plain join, AQE on",
                    lambda s: type_join(s, lake),
                    {**WIDE, **FORCE_SHUFFLE, "spark.sql.adaptive.enabled": "true"},
                    "adaptive skew-join splitting, left to itself",
                ),
            ],
        ),
        Experiment(
            name="r2-join-shape",
            question="Does R2's account self-join need defending against merchant skew?",
            arms=[
                Arm(
                    "plain join",
                    lambda s: layering_join(s, lake),
                    {**NO_AQE, **WIDE},
                    "account keys are evenly spread; the amount filter prunes first",
                ),
                Arm(
                    "salted join",
                    lambda s: layering_join(s, lake, salt_buckets=16),
                    {**NO_AQE, **WIDE},
                    "the same defence applied where there is nothing to defend",
                ),
            ],
        ),
        Experiment(
            name="csv-vs-parquet-read",
            question="What does the batch file's container cost at ingest?",
            arms=[
                Arm(
                    "csv batches",
                    lambda s: batch_read(s, f"{raw}/batches", contract_names),
                    notes="every field parsed from text",
                ),
                Arm(
                    "parquet batches",
                    lambda s: batch_read(s, f"{raw}_parquet/batches", contract_names),
                    notes="columnar, compressed, schema already known",
                ),
                Arm(
                    "csv, 2 of 14 columns",
                    lambda s: batch_read(s, f"{raw}/batches", contract_names, PROJECTION),
                    notes="still parses every line in full to find the commas",
                ),
                Arm(
                    "parquet, 2 of 14 columns",
                    lambda s: batch_read(s, f"{raw}_parquet/batches", contract_names, PROJECTION),
                    notes="reads only those column chunks off disk",
                ),
            ],
        ),
        Experiment(
            name="partition-pruning",
            question="What does partitioning Silver by batch_id buy a single-day query?",
            arms=[
                Arm(
                    "full scan (90 batches)", lambda s: partition_scan(s, lake, None), notes="every partition"
                ),
                Arm(
                    f"one batch ({one_batch})",
                    lambda s: partition_scan(s, lake, one_batch),
                    notes="partition filter pushed into the file listing",
                ),
            ],
        ),
        Experiment(
            name="masking-native-vs-udf",
            question="What does a Python UDF cost against the same hash computed natively?",
            arms=[
                Arm(
                    "native sha2 (what Silver does)",
                    lambda s: masking(s, lake, salt, native=True),
                    notes="stays inside the JVM",
                ),
                Arm(
                    "python udf",
                    lambda s: masking(s, lake, salt, native=False),
                    notes="every row serialized to a Python worker and back",
                ),
            ],
        ),
    ]


def _middle_batch(lake: str) -> str:
    """A partition value that actually exists, chosen from the data.

    Hardcoding a date makes the pruning experiment silently measure a scan of
    nothing the moment someone benchmarks a lake with a different date range.
    """
    from pipeline.session import build_spark

    spark = build_spark(app_name="aml-bench-probe")
    try:
        batches = sorted(
            r.batch_id
            for r in spark.read.format("delta")
            .load(f"{lake}/silver/transactions")
            .select("batch_id")
            .distinct()
            .collect()
        )
    finally:
        spark.stop()
    if not batches:
        raise SystemExit(f"{lake} has no batches to benchmark")
    return batches[len(batches) // 2]


def _fmt_bytes(n: int) -> str:
    if n >= 1 << 30:
        return f"{n / (1 << 30):.2f} GB"
    if n >= 1 << 20:
        return f"{n / (1 << 20):.1f} MB"
    if n >= 1 << 10:
        return f"{n / (1 << 10):.1f} KB"
    return f"{n} B"


def main() -> None:
    lake = sys.argv[1] if len(sys.argv) > 1 else "data/lake_stress"
    raw = sys.argv[2] if len(sys.argv) > 2 else "data/raw_stress"
    out = Path(sys.argv[3] if len(sys.argv) > 3 else "docs/perf_results.json")

    if not Path(lake).exists():
        raise SystemExit(f"{lake} does not exist — see the module docstring for how to build it")

    # ONLY=name,name restricts the run. A cluster pass needs the experiments
    # whose conclusions are plan-level, not all twelve arms on a 2-core worker.
    only = {name for name in os.environ.get("ONLY", "").split(",") if name}

    one_batch = _middle_batch(lake)
    chosen = [e for e in experiments(lake, raw, one_batch) if not only or e.name in only]
    unknown = only - {e.name for e in experiments(lake, raw, one_batch)}
    if unknown:
        raise SystemExit(f"unknown experiment(s) in ONLY: {sorted(unknown)}")

    results = []
    for experiment in chosen:
        print(f"\n## {experiment.name}\n{experiment.question}\n")
        print("| variant | stage wall | shuffle write | shuffle read | spill | worst skew |")
        print("|---|---:|---:|---:|---:|---:|")
        measured = []
        for arm in experiment.arms:
            variant = run_variant(arm.label, arm.work, arm.config, notes=arm.notes)
            measured.append(variant)
            skew = f"{variant.max_skew_ratio:.1f}x" if variant.max_skew_ratio else "-"
            print(
                f"| {arm.label} | {variant.wall_ms / 1000:.1f}s | "
                f"{_fmt_bytes(variant.shuffle_write_bytes)} | {_fmt_bytes(variant.shuffle_read_bytes)} | "
                f"{_fmt_bytes(variant.spill_bytes)} | {skew} |"
            )
        results.append(
            {
                "name": experiment.name,
                "question": experiment.question,
                "variants": [asdict(v) for v in measured],
            }
        )

    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, indent=2) + "\n")
    print(f"\nwrote {out}")


if __name__ == "__main__":
    main()
