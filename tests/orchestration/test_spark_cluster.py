"""Topology rules for the standalone Spark cluster.

These are static assertions over docker-compose.yaml, not a live cluster: they
encode the three things that silently break a containerised standalone cluster,
each of which produces a hang or a confusing error rather than a clear one.

1. Executors read and write the Delta paths *themselves*. If the data volume is
   mounted at a different path in the workers than in the driver, the driver
   plans a job against paths the executors cannot see, and tasks fail with
   FileNotFoundException on a path that plainly exists.
2. Executors dial the driver back. The driver must advertise a hostname the
   workers can resolve, or the application sits waiting for executors forever.
3. Driver and executors must run the same Python and the same libraries, which
   is why every service is built from one image rather than an off-the-shelf
   Spark image plus our dependencies.
"""

from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "docker-compose.yaml"

SPARK_SERVICES = ("spark-master", "spark-worker")
DRIVER_SERVICES = ("airflow-scheduler",)


@pytest.fixture(scope="module")
def compose():
    return yaml.safe_load(COMPOSE.read_text())


def _mounts(service: dict) -> dict[str, str]:
    """host path -> container path, for the service's bind mounts."""
    mounts = {}
    for volume in service.get("volumes", []):
        host, container = volume.split(":")[0], volume.split(":")[1]
        mounts[host] = container
    return mounts


def test_cluster_services_exist(compose):
    for name in SPARK_SERVICES:
        assert name in compose["services"], f"{name} missing from docker-compose.yaml"


def test_data_is_mounted_at_the_same_path_everywhere(compose):
    """Rule 1: executors resolve the driver's paths literally."""
    services = {
        **{s: compose["services"][s] for s in SPARK_SERVICES},
        **{s: compose["services"][s] for s in DRIVER_SERVICES},
    }
    data_paths = set()
    for name, service in services.items():
        mounts = _mounts(service)
        assert "./data" in mounts, f"{name} does not mount ./data — executors could not read the lake"
        data_paths.add(mounts["./data"])
    assert len(data_paths) == 1, f"./data is mounted at differing paths: {data_paths}"


def test_workers_are_built_from_the_project_image(compose):
    """Rule 3: one image means one Python and one set of libraries."""
    for name in SPARK_SERVICES:
        service = compose["services"][name]
        assert "build" in service or "<<" in str(service), (
            f"{name} must reuse the project image, not an off-the-shelf Spark image"
        )
        assert "image" not in service or "apache/spark" not in str(service.get("image", "")), (
            f"{name} must not pull a stock Spark image — Python/library skew breaks executors"
        )


def test_driver_points_at_the_cluster(compose):
    """Rule 2: the flip to cluster mode is configuration, not a code change."""
    for name in DRIVER_SERVICES:
        env = compose["services"][name].get("environment") or {}
        merged = str(compose.get("x-airflow-common", {})) + str(env)
        assert "SPARK_MASTER" in merged, f"{name} has no SPARK_MASTER — it would silently stay local"


def test_driver_host_is_not_pinned_to_a_service_name(compose):
    """`docker compose run` one-offs do not own the service alias.

    Pinning spark.driver.host to `airflow-scheduler` would make executors dial
    the long-running scheduler instead of the one-off container that submitted
    the job, and the application would wait forever. Binding to 0.0.0.0 and
    letting Spark advertise the container's own routable IP works for both.
    SPARK_DRIVER_HOST stays an escape hatch for deployments where it is needed.
    """
    assert "SPARK_DRIVER_HOST" not in COMPOSE.read_text()


def test_master_is_reachable_by_name_on_the_shared_network(compose):
    """Compose's default network resolves service names; the URL must use one."""
    common = str(compose.get("x-airflow-common", {}))
    assert "spark://spark-master:7077" in common, (
        "SPARK_MASTER should address the master by its compose service name"
    )


def test_worker_resources_are_bounded(compose):
    """An unbounded worker takes every core on the host and starves the rest."""
    worker = str(compose["services"]["spark-worker"])
    assert "SPARK_WORKER_CORES" in worker and "SPARK_WORKER_MEMORY" in worker
