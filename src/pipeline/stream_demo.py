"""CLI: python -m pipeline.stream_demo [raw_dir] [lake_dir] [--days N] [--delay S]

Replays generated batch files into a landing directory while two chained
Structured Streaming queries consume them, so the pipeline is watched doing its
job rather than described:

    files land  ->  Bronze stream  ->  Bronze table  ->  Silver stream  ->  Silver + quarantine

The replay runs on a thread and the queries on the main one, because a stream
that has already been handed every file is not demonstrating anything: the
point is that files appear *after* the queries start, and they notice.

The two queries are drained in order at the end — Bronze first, then Silver —
because Silver's source is Bronze's sink. Draining them the other way round
would stop Silver before the last rows it is meant to process exist, which
looks exactly like a bug and is worth seeing once.

    make stream                    # 5 days, half a second apart
    make stream DAYS=30 DELAY=0.1  # the whole month, fast

Needs AML_MASKING_SALT, as any run that writes Silver does.
"""

from __future__ import annotations

import shutil
import sys
import threading
from pathlib import Path

from pipeline.events import RunLog
from pipeline.replay import replay_batches
from pipeline.session import build_spark
from pipeline.silver import resolve_salt
from pipeline.streaming import stream_bronze, stream_silver

CONTRACT = "config/schemas/bronze_transactions.json"
REGISTRY = "config/pii_registry.yaml"


def _arg(flag: str, default: float) -> float:
    return float(sys.argv[sys.argv.index(flag) + 1]) if flag in sys.argv else default


def main() -> None:
    positional = [a for a in sys.argv[1:] if not a.startswith("--") and not _is_value(a)]
    raw_dir = Path(positional[0] if positional else "data/raw")
    lake_dir = Path(positional[1] if len(positional) > 1 else "data/lake_stream")
    days = int(_arg("--days", 5))
    delay = _arg("--delay", 0.5)

    landing = lake_dir / "landing"
    checkpoint = lake_dir / "_checkpoints" / "bronze"
    silver_checkpoint = lake_dir / "_checkpoints" / "silver"
    bronze = lake_dir / "bronze" / "transactions"
    silver = lake_dir / "silver" / "transactions"
    quarantine = lake_dir / "silver" / "quarantine"
    # A demo starts from nothing: a stale checkpoint would skip the files this
    # run is about to emit, and the stream would sit there looking broken.
    shutil.rmtree(lake_dir, ignore_errors=True)
    landing.mkdir(parents=True, exist_ok=True)

    # Read before any Spark work: failing on a missing salt after a minute of
    # streaming is a worse experience than failing immediately.
    salt = resolve_salt()
    run_log = RunLog(lake_dir / "events.jsonl")
    spark = build_spark(app_name="aml-stream-demo")

    emitted: list[Path] = []

    def feed() -> None:
        replay_batches(
            raw_dir / "batches",
            landing,
            delay_seconds=delay,
            limit=days,
            on_emit=lambda p: (emitted.append(p), print(f"  landed {p.name}")),
        )

    feeder = threading.Thread(target=feed, daemon=True)
    print(f"replaying {days} day(s) from {raw_dir} into {landing}, {delay}s apart")
    feeder.start()

    try:
        bronze_query = stream_bronze(
            spark,
            str(landing),
            str(bronze),
            CONTRACT,
            checkpoint_dir=str(checkpoint),
            trigger_seconds=1.0,
            run_log=run_log,
        )
        # Silver cannot start until Bronze exists — a Delta stream needs a table
        # to read, and the first micro-batch is what creates it.
        while not (bronze / "_delta_log").exists():
            bronze_query.awaitTermination(200)
        silver_query = stream_silver(
            spark,
            bronze_path=str(bronze),
            silver_path=str(silver),
            quarantine_path=str(quarantine),
            accounts_csv=str(raw_dir / "accounts.csv"),
            contract_path=CONTRACT,
            registry_path=REGISTRY,
            salt=salt,
            checkpoint_dir=str(silver_checkpoint),
            trigger_seconds=1.0,
            run_log=run_log,
        )

        feeder.join()
        # Drain in dependency order: Bronze's sink is Silver's source, so
        # stopping Silver first would leave the last batches unprocessed.
        bronze_query.processAllAvailable()
        bronze_query.stop()
        silver_query.processAllAvailable()
        silver_query.stop()

        def count(path):
            return spark.read.format("delta").load(str(path)).count()

        batches = spark.read.format("delta").load(str(bronze)).select("batch_id").distinct().count()
        print(f"\nstreamed {count(bronze)} rows across {batches} batch(es) into {bronze}")
        print(f"  silver     {count(silver)}")
        print(f"  quarantine {count(quarantine)}")
        print(f"events: {lake_dir / 'events.jsonl'}")
    finally:
        spark.stop()


def _is_value(arg: str) -> bool:
    """Positional detection has to skip the value that follows a flag."""
    index = sys.argv.index(arg)
    return index > 0 and sys.argv[index - 1].startswith("--")


if __name__ == "__main__":
    main()
