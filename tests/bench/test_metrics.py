"""The benchmark evidence source: Spark's own event log.

A performance document whose numbers came from squinting at the Spark UI is an
anecdote — the UI is gone when the application ends, and nobody can reproduce a
screenshot. Spark writes the same data it renders there to a JSON-lines event
log, so these read it back and turn it into numbers a test can assert on and a
reader can regenerate.

The field names below are not invented: they were read off a real event log
written by the pinned Spark. `test_reader_survives_real_spark` is what keeps
them honest, because a Spark upgrade that renamed a metric would otherwise
leave every number silently zero while the suite stayed green.
"""

import json

import pytest

from bench.metrics import newest_event_log, read_stage_metrics

# Shapes taken verbatim from a real event log; only the values are invented.
STAGE_COMPLETED = {
    "Event": "SparkListenerStageCompleted",
    "Stage Info": {
        "Stage ID": 3,
        "Stage Attempt ID": 0,
        "Stage Name": "collect at demo.py:11",
        "Number of Tasks": 4,
        "Submission Time": 1_000_000,
        "Completion Time": 1_000_900,
        "Accumulables": [
            {"Name": "internal.metrics.shuffle.write.bytesWritten", "Value": 4096},
            {"Name": "internal.metrics.shuffle.read.remoteBytesRead", "Value": 1024},
            {"Name": "internal.metrics.shuffle.read.localBytesRead", "Value": 512},
            {"Name": "internal.metrics.input.recordsRead", "Value": 200_000},
            {"Name": "some.user.accumulator", "Value": 7},
        ],
    },
}


def _task_end(stage_id: int, run_time: int, *, failed: bool = False, spill: int = 0) -> dict:
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": stage_id,
        "Task Info": {"Task ID": 0, "Failed": failed, "Killed": False},
        "Task Metrics": {
            "Executor Run Time": run_time,
            "Memory Bytes Spilled": spill,
            "Disk Bytes Spilled": spill,
        },
    }


@pytest.fixture
def log_file(tmp_path):
    def write(events, name="app-123"):
        path = tmp_path / name
        path.write_text("\n".join(json.dumps(e) for e in events))
        return path

    return write


class TestStageMetrics:
    def test_one_entry_per_completed_stage(self, log_file):
        [stage] = read_stage_metrics(log_file([STAGE_COMPLETED]))
        assert (stage.stage_id, stage.name, stage.tasks) == (3, "collect at demo.py:11", 4)

    def test_wall_time_spans_submission_to_completion(self, log_file):
        [stage] = read_stage_metrics(log_file([STAGE_COMPLETED]))
        assert stage.wall_ms == 900

    def test_shuffle_bytes_come_from_the_stage_accumulables(self, log_file):
        [stage] = read_stage_metrics(log_file([STAGE_COMPLETED]))
        assert stage.shuffle_write_bytes == 4096
        # Remote and local reads are the same metric split by locality.
        assert stage.shuffle_read_bytes == 1536

    def test_input_records_are_captured(self, log_file):
        [stage] = read_stage_metrics(log_file([STAGE_COMPLETED]))
        assert stage.input_records == 200_000

    def test_a_stage_with_no_accumulables_reads_as_zero_not_a_crash(self, log_file):
        bare = json.loads(json.dumps(STAGE_COMPLETED))
        bare["Stage Info"]["Accumulables"] = []
        [stage] = read_stage_metrics(log_file([bare]))
        assert (stage.shuffle_read_bytes, stage.shuffle_write_bytes) == (0, 0)


class TestTaskLevelSkew:
    """Skew is invisible in stage totals — it lives in the task distribution.

    A stage whose tasks take 1s, 1s, 1s, 30s has the same total as one where
    every task takes 8s, and only the first is a salting candidate.
    """

    def test_task_run_times_are_grouped_by_stage(self, log_file):
        events = [STAGE_COMPLETED, _task_end(3, 100), _task_end(3, 200), _task_end(99, 5000)]
        [stage] = read_stage_metrics(log_file(events))
        assert sorted(stage.task_run_times_ms) == [100, 200]

    def test_skew_ratio_is_slowest_over_median(self, log_file):
        events = [STAGE_COMPLETED] + [_task_end(3, t) for t in (1000, 1000, 1000, 30_000)]
        [stage] = read_stage_metrics(log_file(events))
        assert stage.skew_ratio == pytest.approx(30.0)

    def test_a_balanced_stage_has_skew_ratio_one(self, log_file):
        events = [STAGE_COMPLETED] + [_task_end(3, 800) for _ in range(4)]
        [stage] = read_stage_metrics(log_file(events))
        assert stage.skew_ratio == pytest.approx(1.0)

    def test_skew_ratio_is_none_when_no_tasks_reported(self, log_file):
        [stage] = read_stage_metrics(log_file([STAGE_COMPLETED]))
        assert stage.skew_ratio is None

    def test_failed_tasks_do_not_count_toward_the_distribution(self, log_file):
        """A task killed at 60s is not evidence of skew, it is evidence of a kill."""
        events = [STAGE_COMPLETED, _task_end(3, 100), _task_end(3, 60_000, failed=True)]
        [stage] = read_stage_metrics(log_file(events))
        assert stage.task_run_times_ms == [100]

    def test_spill_sums_memory_and_disk_across_tasks(self, log_file):
        events = [STAGE_COMPLETED, _task_end(3, 100, spill=64), _task_end(3, 100, spill=32)]
        [stage] = read_stage_metrics(log_file(events))
        assert stage.spill_bytes == 192  # (64 + 64) + (32 + 32)


class TestExcludingTableMetadataWork:
    """Reading a Delta table replays its transaction log, and that costs stages.

    Those stages are real work, but they are a property of the table's metadata
    — how many commits it has — not of the plan under test. Leaving them in put
    a constant ~96 KB of shuffle on every arm of every experiment, including a
    pure map that shuffles nothing, and made the skew ratios meaningless
    because Delta's one-task stages dominated them.
    """

    def _stage(self, stage_id, name):
        event = json.loads(json.dumps(STAGE_COMPLETED))
        event["Stage Info"]["Stage ID"] = stage_id
        event["Stage Info"]["Stage Name"] = name
        return event

    def test_delta_log_replay_stages_are_dropped(self, log_file):
        events = [
            self._stage(1, "$anonfun$recordDeltaOperationInternal$1 at DatabricksLogging.scala:77"),
            self._stage(2, "save at NativeMethodAccessorImpl.java:0"),
        ]
        kept = read_stage_metrics(log_file(events), exclude_metadata=True)
        assert [s.stage_id for s in kept] == [2]

    def test_nothing_is_dropped_when_the_caller_does_not_ask(self, log_file):
        events = [
            self._stage(1, "$anonfun$recordDeltaOperationInternal$1 at DatabricksLogging.scala:77"),
            self._stage(2, "save at NativeMethodAccessorImpl.java:0"),
        ]
        assert len(read_stage_metrics(log_file(events))) == 2

    def test_an_ordinary_stage_mentioning_save_is_kept(self, log_file):
        [stage] = read_stage_metrics(
            log_file([self._stage(4, "count at Foo.scala:1")]), exclude_metadata=True
        )
        assert stage.stage_id == 4


class TestFindingTheLog:
    def test_newest_log_wins(self, tmp_path):
        old, new = tmp_path / "app-1", tmp_path / "app-2"
        old.write_text("{}")
        new.write_text("{}")
        import os

        os.utime(old, (1, 1))
        assert newest_event_log(tmp_path) == new

    def test_in_progress_logs_are_ignored_when_a_finished_one_exists(self, tmp_path):
        done, running = tmp_path / "app-1", tmp_path / "app-2.inprogress"
        done.write_text("{}")
        running.write_text("{}")
        import os

        os.utime(done, (1, 1))  # older, but finished
        assert newest_event_log(tmp_path) == done

    def test_an_empty_directory_is_an_error_not_a_none(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            newest_event_log(tmp_path)


# Runs in a subprocess on purpose. The suite shares one session-scoped
# SparkSession, and `getOrCreate()` would hand that one back — silently
# ignoring `spark.eventLog.enabled` and leaving no log to read. A separate
# interpreter is the only way this test measures what it claims to.
_REAL_SPARK_PROBE = """
import sys
from pyspark.sql import SparkSession

log_dir = sys.argv[1]
spark = (
    SparkSession.builder.master("local[2]")
    .appName("bench-metrics-contract")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", "file://" + log_dir)
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
try:
    # A shuffle, so shuffle metrics are non-zero and there is more than one stage.
    spark.range(0, 50_000).selectExpr("id", "id % 8 as k").groupBy("k").count().collect()
finally:
    spark.stop()
"""


def test_reader_survives_real_spark(tmp_path):
    """The guard the unit tests cannot be: real Spark, real event log.

    Every field name in this file is a promise about Spark's serialization
    format. If an upgrade renames one, the unit tests keep passing against
    their own fixtures while every measured number silently becomes zero — the
    exact failure mode this project has been bitten by three times.
    """
    import subprocess
    import sys

    log_dir = tmp_path / "evlog"
    log_dir.mkdir()
    completed = subprocess.run(
        [sys.executable, "-c", _REAL_SPARK_PROBE, str(log_dir)],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert completed.returncode == 0, completed.stderr[-2000:]

    stages = read_stage_metrics(newest_event_log(log_dir))

    assert stages, "no completed stages parsed out of a real event log"
    assert any(s.input_records > 0 for s in stages), "input records never populated"
    assert any(s.shuffle_write_bytes > 0 for s in stages), "shuffle write bytes never populated"
    assert any(s.task_run_times_ms for s in stages), "no per-task timings parsed"
    assert all(s.wall_ms >= 0 for s in stages)
