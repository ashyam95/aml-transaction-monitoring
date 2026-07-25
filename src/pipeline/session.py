"""SparkSession factory with Delta Lake configured for local mode."""

from __future__ import annotations

import glob
import os

from pyspark.sql import SparkSession


def _delta_jars_baked() -> bool:
    """True when the Delta jars sit in pyspark's own jar dir (the Docker image
    bakes them there), so the Ivy fetch can be skipped and sessions start
    offline."""
    import pyspark

    return bool(glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "delta-spark_*.jar")))


def build_spark(app_name: str = "aml-pipeline", master: str = "local[2]") -> SparkSession:
    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if _delta_jars_baked():
        return builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()
