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
"""

from __future__ import annotations

import glob
import os

from pyspark.sql import SparkSession

LOCAL_MASTER = "local[2]"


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
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
    )
    for key, value in cluster_config(master).items():
        builder = builder.config(key, value)

    if _delta_jars_baked():
        return builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()
