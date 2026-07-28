"""Run one variant in its own Spark application and read back what it cost.

**One application per variant, on purpose.** Spark writes one event log per
application, so a fresh application makes attribution unambiguous: every stage
in the log belongs to the variant under test. The alternative — several
variants in one session, separated by tracking stage-id watermarks — is fewer
seconds and more ways to quietly mis-attribute a stage.

The price is that every variant pays a cold JVM. Both arms of a comparison pay
it equally, so the comparison holds, but it is why **shuffle bytes and spill
are the headline numbers here and wall time is reported as secondary**. Bytes
moved across the network is a property of the plan; milliseconds on a
two-core container are a property of the afternoon.

The measured action is a `noop` write. It forces every column to be computed
and every row to be produced, without timing a disk sink that is not part of
the question being asked.
"""

from __future__ import annotations

import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from bench.experiments import Variant
from bench.metrics import newest_event_log, read_stage_metrics
from pipeline.session import LOCAL_MASTER, resolve_master, shuffle_partitions

Work = Callable[[SparkSession], DataFrame]


def run_variant(
    label: str,
    work: Work,
    config: dict[str, str] | None = None,
    notes: str = "",
    app_name: str = "aml-bench",
) -> Variant:
    """Execute `work` in a fresh application and summarise its event log."""
    event_dir = Path(tempfile.mkdtemp(prefix="aml-bench-evlog-"))
    try:
        spark = _build(app_name, event_dir, config or {})
        try:
            work(spark).write.format("noop").mode("overwrite").save()
        finally:
            spark.stop()
        stages = read_stage_metrics(newest_event_log(event_dir), exclude_metadata=True)
    finally:
        shutil.rmtree(event_dir, ignore_errors=True)

    skews = [s.skew_ratio for s in stages if s.skew_ratio is not None]
    return Variant(
        label=label,
        # Stage wall times overlap when stages run concurrently, so this is the
        # span of executor-side work, not a stopwatch on the whole application.
        wall_ms=sum(s.wall_ms for s in stages),
        input_records=sum(s.input_records for s in stages),
        shuffle_read_bytes=sum(s.shuffle_read_bytes for s in stages),
        shuffle_write_bytes=sum(s.shuffle_write_bytes for s in stages),
        spill_bytes=sum(s.spill_bytes for s in stages),
        max_skew_ratio=max(skews) if skews else None,
        notes=notes,
    )


def _build(app_name: str, event_log_dir: Path, config: dict[str, str]) -> SparkSession:
    """A session with event logging on, plus this variant's configuration.

    Event logging has to be set before the context exists, which is why this
    does not go through `pipeline.session.build_spark` — that factory
    deliberately describes the *pipeline's* session, and a benchmark-only
    logging flag does not belong in it.
    """
    # getOrCreate() hands back a live session and silently ignores every config
    # below it, which would report one variant's configuration under another
    # variant's label — a wrong number that looks like a real result.
    if SparkSession.getActiveSession() is not None:
        raise RuntimeError(
            "a SparkSession is already active; each benchmark variant needs its own "
            "application or its configuration will be silently ignored"
        )

    master = resolve_master() or LOCAL_MASTER
    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions(master)))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_log_dir.as_uri())
    )
    from pipeline.session import _delta_jars_baked, cluster_config

    for key, value in cluster_config(master).items():
        builder = builder.config(key, value)
    for key, value in config.items():
        builder = builder.config(key, value)

    if _delta_jars_baked():
        return builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()
