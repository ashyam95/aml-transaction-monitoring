"""How the session decides where to run.

The same code runs on a laptop and against a cluster; the only difference is
where `build_spark` points. Making that an environment variable rather than a
code change is what lets the DAG, the CLI, and the tests stay identical between
the two — and it is exactly how a real deployment differs from a dev box.
"""

from pipeline.session import cluster_config, resolve_master


def test_defaults_to_local_when_nothing_is_set(monkeypatch):
    monkeypatch.delenv("SPARK_MASTER", raising=False)
    assert resolve_master(None) == "local[2]"


def test_env_var_selects_the_cluster(monkeypatch):
    monkeypatch.setenv("SPARK_MASTER", "spark://spark-master:7077")
    assert resolve_master(None) == "spark://spark-master:7077"


def test_explicit_argument_beats_the_environment(monkeypatch):
    """A caller that names a master means it — tests rely on this."""
    monkeypatch.setenv("SPARK_MASTER", "spark://spark-master:7077")
    assert resolve_master("local[1]") == "local[1]"


def test_blank_env_var_is_treated_as_unset(monkeypatch):
    """Compose passes through empty strings for unset variables."""
    monkeypatch.setenv("SPARK_MASTER", "")
    assert resolve_master(None) == "local[2]"


def test_cluster_mode_advertises_the_driver(monkeypatch):
    """Executors dial the driver back; in containers it must advertise a
    reachable host and bind to all interfaces, or the job hangs in ACCEPTED."""
    monkeypatch.setenv("SPARK_MASTER", "spark://spark-master:7077")
    monkeypatch.setenv("SPARK_DRIVER_HOST", "airflow-scheduler")
    config = cluster_config("spark://spark-master:7077")
    assert config["spark.driver.host"] == "airflow-scheduler"
    assert config["spark.driver.bindAddress"] == "0.0.0.0"


def test_local_mode_sets_no_driver_networking(monkeypatch):
    monkeypatch.delenv("SPARK_DRIVER_HOST", raising=False)
    assert cluster_config("local[2]") == {}
