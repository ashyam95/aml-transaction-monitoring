"""SparkSession factory: identical code on a laptop and against a cluster.

Where Spark runs is configuration, not a code change. `SPARK_MASTER` unset means
`local[2]` — a laptop, CI, the test suite. Set to `spark://spark-master:7077` it
submits to the standalone cluster in docker-compose.yaml, and nothing else about
the pipeline differs. That split is the whole point: the same functions the CLI
calls are the ones the DAG calls are the ones the cluster runs.

Cluster mode adds one requirement local mode does not have: executors open a
connection *back* to the driver, so the driver must bind where they can reach
it. Without that the application registers and then waits forever for executors
that cannot dial home — a hang, not an error, which is why it is encoded here
rather than remembered.

The driver's *advertised* host is deliberately left to Spark, which picks the
container's own routable IP. Pinning it to a Compose service name would break
`docker compose run`: a one-off container does not own that alias, so executors
would dial the long-running service instead. `SPARK_DRIVER_HOST` overrides it
for deployments that genuinely need a fixed name.

`SPARK_SHUFFLE_PARTITIONS` overrides how finely shuffles are split. It defaults
by where you are running, for a measured reason — see `shuffle_partitions`.
"""

from __future__ import annotations

import glob
import os

from pyspark.sql import SparkSession

LOCAL_MASTER = "local[2]"
# Small enough that the test suite is not 200 tasks of scheduling overhead per
# shuffle; far too small for real data. See shuffle_partitions() below.
LOCAL_SHUFFLE_PARTITIONS = 4
# Spark's own default, and generous on purpose: AQE can merge partitions that
# turn out too small, but it cannot split ones that turn out too big.
CLUSTER_SHUFFLE_PARTITIONS = 200


def _delta_jars_baked() -> bool:
    """True when the Delta jars sit in pyspark's own jar dir (the Docker image
    bakes them there), so the Ivy fetch can be skipped and sessions start
    offline."""
    import pyspark

    return bool(glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "delta-spark_*.jar")))


def resolve_master(master: str | None = None) -> str:
    """An explicit argument wins, then `SPARK_MASTER`, then local.

    Compose passes unset variables through as empty strings, so a blank value
    has to mean "unset" rather than "a master called ''".
    """
    if master:
        return master
    return os.environ.get("SPARK_MASTER") or LOCAL_MASTER


def shuffle_partitions(master: str) -> int:
    """How many pieces a shuffle is split into — a laptop and a cluster differ.

    4 is right for a laptop and the test suite, where 200 tiny tasks per shuffle
    is pure scheduling overhead. It is wrong for real data: measured on 2.9M
    rows, the Silver account join spills 1.09 GB to disk at 4 partitions and
    nothing at 16 (`docs/performance.md`).

    Setting it *too high* is the cheaper mistake, because Adaptive Query
    Execution coalesces small partitions back together at runtime. It cannot do
    the reverse — AQE never splits a partition that is too big, so a low value
    is a floor it cannot lift, which is why 4-with-AQE still spilled the full
    1.09 GB. Hence a generous cluster default and a small local one.
    """
    override = os.environ.get("SPARK_SHUFFLE_PARTITIONS") or ""
    if override:
        try:
            return int(override)
        except ValueError:
            raise ValueError(f"SPARK_SHUFFLE_PARTITIONS must be an integer, got {override!r}") from None
    return LOCAL_SHUFFLE_PARTITIONS if master.startswith("local") else CLUSTER_SHUFFLE_PARTITIONS


def cluster_config(master: str) -> dict[str, str]:
    """Driver networking, needed only when executors live in other containers."""
    if master.startswith("local"):
        return {}
    config = {"spark.driver.bindAddress": "0.0.0.0"}
    host = os.environ.get("SPARK_DRIVER_HOST")
    if host:
        config["spark.driver.host"] = host
    return config


def build_spark(app_name: str = "aml-pipeline", master: str | None = None) -> SparkSession:
    master = resolve_master(master)
    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions(master)))
        .config("spark.ui.showConsoleProgress", "false")
    )
    for key, value in cluster_config(master).items():
        builder = builder.config(key, value)

    if _delta_jars_baked():
        return builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()
