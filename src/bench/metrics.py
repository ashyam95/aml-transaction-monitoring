"""Read Spark's event log back as numbers.

Spark renders the Web UI from a stream of listener events, and with
`spark.eventLog.enabled` it writes those same events to a JSON-lines file. That
file outlives the application, which the UI does not — so it, not a screenshot,
is what a reproducible benchmark cites.

Two granularities matter here and they answer different questions:

* **Stage totals** — how much work, how much shuffle. This is what tells you a
  broadcast join moved 0 bytes across the network where a shuffle join moved
  hundreds of megabytes.
* **Per-task timings** — how *evenly* that work was spread. Skew is invisible in
  a stage total: tasks of 1s, 1s, 1s, 30s cost the same as four of 8s, and only
  the first is worth salting. `skew_ratio` is the number that separates them.

The `Name`/`Value` strings below are Spark's serialization format, read off a
real log rather than assumed. `tests/bench/test_metrics.py` pins them against
an actual Spark run for exactly that reason.
"""

from __future__ import annotations

import json
import statistics
from dataclasses import dataclass, field
from pathlib import Path

# Stage-level accumulator names -> the attribute they feed.
SHUFFLE_READ = (
    "internal.metrics.shuffle.read.remoteBytesRead",
    "internal.metrics.shuffle.read.localBytesRead",
)
SHUFFLE_WRITE = ("internal.metrics.shuffle.write.bytesWritten",)
INPUT_RECORDS = ("internal.metrics.input.recordsRead",)

# Reading a Delta table replays its transaction log, and Spark runs real stages
# to do it. They are named after Delta's own internals. Their cost scales with
# the number of commits the table has, not with the query, so counting them
# puts the same constant on every arm of a comparison — which is how a pure map
# with no shuffle at all came to report 96 KB of it.
METADATA_STAGE_MARKERS = ("recordDeltaOperation", "DatabricksLogging", "DeltaLog")


@dataclass
class StageMetrics:
    stage_id: int
    name: str
    tasks: int
    wall_ms: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    input_records: int = 0
    spill_bytes: int = 0
    task_run_times_ms: list[int] = field(default_factory=list)

    @property
    def skew_ratio(self) -> float | None:
        """Slowest task over the median one; 1.0 is a perfectly even stage.

        None when no task events were recorded, which is not the same as a
        balanced stage and must not be reported as 1.0.
        """
        if not self.task_run_times_ms:
            return None
        median = statistics.median(self.task_run_times_ms)
        if median == 0:
            return None
        return max(self.task_run_times_ms) / median


def _accumulated(accumulables: list[dict], names: tuple[str, ...]) -> int:
    total = 0
    for entry in accumulables:
        if entry.get("Name") in names:
            try:
                total += int(entry.get("Value") or 0)
            except (TypeError, ValueError):
                # Spark serializes some accumulator values as non-numeric
                # strings; those are never the byte counters we ask for here.
                continue
    return total


def is_metadata_stage(name: str) -> bool:
    return any(marker in name for marker in METADATA_STAGE_MARKERS)


def read_stage_metrics(path: str | Path, *, exclude_metadata: bool = False) -> list[StageMetrics]:
    """Parse one event log into per-stage metrics, in stage-id order.

    `exclude_metadata` drops the stages Delta spends reconstructing a snapshot,
    leaving the stages that belong to the query being measured. Off by default:
    a general-purpose reader should report what the log says, and only the
    benchmark knows that table metadata is not the thing under test.
    """
    stages: dict[int, StageMetrics] = {}
    task_times: dict[int, list[int]] = {}
    spills: dict[int, int] = {}

    with open(path) as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                # A log for a still-running application can end mid-line.
                continue

            kind = event.get("Event")
            if kind == "SparkListenerStageCompleted":
                info = event["Stage Info"]
                accumulables = info.get("Accumulables") or []
                stage_id = info["Stage ID"]
                submitted, completed = info.get("Submission Time"), info.get("Completion Time")
                stages[stage_id] = StageMetrics(
                    stage_id=stage_id,
                    name=info.get("Stage Name", ""),
                    tasks=info.get("Number of Tasks", 0),
                    wall_ms=(completed - submitted) if submitted and completed else 0,
                    shuffle_read_bytes=_accumulated(accumulables, SHUFFLE_READ),
                    shuffle_write_bytes=_accumulated(accumulables, SHUFFLE_WRITE),
                    input_records=_accumulated(accumulables, INPUT_RECORDS),
                )
            elif kind == "SparkListenerTaskEnd":
                info = event.get("Task Info") or {}
                if info.get("Failed") or info.get("Killed"):
                    # A task that died at 60s is evidence of a failure, not of
                    # skew, and averaging it in would misdirect the tuning.
                    continue
                metrics = event.get("Task Metrics") or {}
                stage_id = event["Stage ID"]
                task_times.setdefault(stage_id, []).append(int(metrics.get("Executor Run Time") or 0))
                spills[stage_id] = (
                    spills.get(stage_id, 0)
                    + int(metrics.get("Memory Bytes Spilled") or 0)
                    + int(metrics.get("Disk Bytes Spilled") or 0)
                )

    for stage_id, stage in stages.items():
        stage.task_run_times_ms = task_times.get(stage_id, [])
        stage.spill_bytes = spills.get(stage_id, 0)
    ordered = [stages[key] for key in sorted(stages)]
    if exclude_metadata:
        ordered = [s for s in ordered if not is_metadata_stage(s.name)]
    return ordered


def newest_event_log(directory: str | Path) -> Path:
    """The most recent log in `directory`, preferring finished applications.

    Spark appends `.inprogress` until the application stops cleanly. A finished
    log is always the better evidence, even when an unfinished one is newer —
    benchmarks read this after `spark.stop()`, so an `.inprogress` file usually
    means a run that crashed.
    """
    candidates = [p for p in Path(directory).iterdir() if p.is_file()]
    if not candidates:
        raise FileNotFoundError(f"no Spark event log in {directory} — is spark.eventLog.enabled set?")
    finished = [p for p in candidates if p.suffix != ".inprogress"]
    return max(finished or candidates, key=lambda p: p.stat().st_mtime)
