"""CLI: python -m pipeline.stream_demo [raw_dir] [lake_dir] [--days N] [--delay S]

Replays generated batch files into a landing directory while a Structured
Streaming query ingests them, so the two halves are watched doing their jobs
rather than described.

The replay runs on a thread and the stream on the main one, because a stream
that has already been handed every file is not demonstrating anything: the
point is that files appear *after* the query starts, and the query notices.

    make stream                    # 5 days, half a second apart
    make stream DAYS=30 DELAY=0.1  # the whole month, fast
"""

from __future__ import annotations

import shutil
import sys
import threading
from pathlib import Path

from pipeline.events import RunLog
from pipeline.replay import replay_batches
from pipeline.session import build_spark
from pipeline.streaming import stream_bronze

CONTRACT = "config/schemas/bronze_transactions.json"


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
    bronze = lake_dir / "bronze" / "transactions"
    # A demo starts from nothing: a stale checkpoint would skip the files this
    # run is about to emit, and the stream would sit there looking broken.
    shutil.rmtree(lake_dir, ignore_errors=True)
    landing.mkdir(parents=True, exist_ok=True)

    run_log = RunLog(lake_dir / "events.jsonl")
    spark = build_spark(app_name="aml-bronze-stream")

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
        query = stream_bronze(
            spark,
            str(landing),
            str(bronze),
            CONTRACT,
            checkpoint_dir=str(checkpoint),
            trigger_seconds=1.0,
            run_log=run_log,
        )
        feeder.join()
        # The feeder is done; let the query drain what it has not seen yet.
        query.processAllAvailable()
        query.stop()

        rows = spark.read.format("delta").load(str(bronze)).count()
        batches = spark.read.format("delta").load(str(bronze)).select("batch_id").distinct().count()
        print(f"\nstreamed {rows} rows across {batches} batch(es) into {bronze}")
        print(f"events: {lake_dir / 'events.jsonl'}")
    finally:
        spark.stop()


def _is_value(arg: str) -> bool:
    """Positional detection has to skip the value that follows a flag."""
    index = sys.argv.index(arg)
    return index > 0 and sys.argv[index - 1].startswith("--")


if __name__ == "__main__":
    main()
