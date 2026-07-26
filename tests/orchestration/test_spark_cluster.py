"""Topology rules for the standalone Spark cluster.

These are static assertions over docker-compose.yaml, not a live cluster: they
encode the three things that silently break a containerised standalone cluster,
each of which produces a hang or a confusing error rather than a clear one.

1. Executors read and write the Delta paths *themselves*. If the data volume is
   mounted at a different path in the workers than in the driver, the driver
   plans a job against paths the executors cannot see, and tasks fail with
   FileNotFoundException on a path that plainly exists.
2. Executors dial the driver back, so the driver must bind where they can reach
   it — and must *not* advertise a hostname it does not own, or the application
   sits waiting for executors forever.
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
    """Rule 2: the flip to cluster mode is configuration, not a code change.

    Asserted on the service's own resolved environment — PyYAML expands the
    `<<` merge key, so this fails if a service stops inheriting the anchor.
    Searching the anchor's text as well would make the test unfailable.
    """
    for name in DRIVER_SERVICES:
        env = compose["services"][name].get("environment") or {}
        assert "SPARK_MASTER" in env, f"{name} has no SPARK_MASTER — it would silently stay local"
        assert "spark-master:7077" in env["SPARK_MASTER"], (
            f"{name}'s SPARK_MASTER does not address the cluster: {env['SPARK_MASTER']}"
        )


def test_driver_host_is_not_pinned_to_a_service_name(compose):
    """`docker compose run` one-offs do not own the service alias.

    Pinning spark.driver.host to `airflow-scheduler` would make executors dial
    the long-running scheduler instead of the one-off container that submitted
    the job, and the application would wait forever. Binding to 0.0.0.0 and
    letting Spark advertise the container's own routable IP works for both.
    SPARK_DRIVER_HOST stays an escape hatch for deployments where it is needed.

    Asserted against parsed environments, not raw text: a grep would red on a
    comment that merely names the variable, and would miss a pin written as a
    `spark.driver.host` config instead.
    """
    for name in (*SPARK_SERVICES, *DRIVER_SERVICES):
        env = compose["services"][name].get("environment") or {}
        assert "SPARK_DRIVER_HOST" not in env, f"{name} pins the driver host; see this test's docstring"
        assert "spark.driver.host" not in str(env), f"{name} pins spark.driver.host directly"


def test_master_is_addressed_by_service_name(compose):
    """Compose's default network resolves service names; the URL must use one.

    An IP or localhost would work from the host and fail from inside a
    container — the kind of URL that passes a manual check and breaks the DAG.
    The value is a `${VAR-default}` interpolation, so the assertion is on the
    URL it embeds rather than on the whole string.
    """
    for name in DRIVER_SERVICES:
        url = (compose["services"][name].get("environment") or {})["SPARK_MASTER"]
        assert "spark://spark-master:" in url, f"{name} should address the master by name: {url}"
        for unreachable in ("localhost", "127.0.0.1", "0.0.0.0"):
            assert unreachable not in url, (
                f"{name} points at {unreachable}, unreachable from other containers"
            )


def test_worker_resources_are_bounded(compose):
    """An unbounded worker takes every core on the host and starves the rest."""
    worker = str(compose["services"]["spark-worker"])
    assert "SPARK_WORKER_CORES" in worker and "SPARK_WORKER_MEMORY" in worker


def test_driver_waits_for_a_worker_not_just_a_master(compose):
    """A master with no workers accepts the application and never runs it.

    The app registers, shows RUNNING, and every task waits for an executor that
    will never be offered — a hang with no error, on a cold `compose run`.
    """
    for name in DRIVER_SERVICES:
        depends = compose["services"][name].get("depends_on") or {}
        assert "spark-worker" in depends, f"{name} can start before any worker exists"
