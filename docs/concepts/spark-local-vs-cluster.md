# Running Spark for real — `local[2]` vs a standalone cluster

Every Spark example runs `local[*]`, and it hides the thing that makes Spark
Spark: in local mode the driver and the executors are **threads in one JVM, in
one process, on one filesystem**. Nothing has to be shipped, nothing has to be
reachable, and nothing can disagree about a path. The moment executors become
separate processes on separate machines, three assumptions break at once — and
they break as *hangs* and *impossible-looking errors*, not as clean failures.

This project runs both. `SPARK_MASTER` unset means `local[2]`; set to
`spark://spark-master:7077` the same code submits to the standalone cluster in
`docker-compose.yaml`. That is the entire difference:

```python
def resolve_master(master=None):
    if master:
        return master
    return os.environ.get("SPARK_MASTER") or "local[2]"
```

Keeping it an environment variable rather than a code path is the point. The
CLI, the DAG, and the test suite are byte-identical between the two.

## The topology

| Piece | Local mode | Standalone cluster |
|---|---|---|
| **Driver** | your process | your process (here: the Airflow task container) |
| **Master** | — | a coordinator that hands out executors; owns no data |
| **Worker** | — | a daemon per machine that launches executor JVMs |
| **Executor** | a thread | a separate JVM, possibly on another host |

The master is a scheduler, not a compute node, and *not* a coordinator for your
data: executors talk to storage directly and to the driver directly. It hands
out resources and then gets out of the way.

## The three things that break, and how each announces itself

Each of these cost a real debugging cycle here, and none produced a message
naming the actual problem.

### 1. Executors resolve the driver's paths literally

The driver plans a job containing paths like
`/opt/airflow/project/data/lake/silver/transactions`, and every executor opens
*that exact string* on its own filesystem. Mount the data at a different point
in the workers and you get `FileNotFoundException` on a path you can `ls`
yourself. Nothing warns you at submit time.

So the compose file mounts `./data` at the same path in the workers as in the
driver, and a test asserts it:

```python
assert len(data_paths) == 1, f"./data is mounted at differing paths: {data_paths}"
```

In production this is why object storage wins: `s3://bucket/table` means the
same thing everywhere, with no mount to get wrong. A shared mount is the
local-cluster stand-in for that property.

### 2. Executors dial the driver back

Executors open connections *to* the driver for task assignment and results, so
the driver must advertise an address they can reach and bind where they can
reach it. Get it wrong and the application registers with the master, shows as
RUNNING, and waits forever. No error — a hang.

`cluster_config()` sets `spark.driver.bindAddress=0.0.0.0` in cluster mode and
lets Spark advertise the container's own routable IP.

**What not to do:** pin `spark.driver.host` to the compose service name. A
`docker compose run` one-off container does *not* own that alias — the
long-running service does — so executors would dial the wrong container and the
job would hang. `SPARK_DRIVER_HOST` remains an escape hatch for deployments
that genuinely need a fixed hostname, and a test asserts compose does not set
it.

### 3. Driver and executors must agree on Python and libraries

The driver pickles Python closures and executors unpickle them. Different Python
minor versions, or a library present on one side only, surfaces as a pickling
error or a `ModuleNotFoundError` deep in a task — attributed to your code, not
to the environment.

The cluster therefore runs the **same image** as the pipeline, and both roles
launch from the Spark distribution that ships inside pyspark
(`site-packages/pyspark/bin/spark-class`). No second image, no chance of the
cluster running a different Spark than the driver's pyspark expects.

That last point has a corollary worth knowing: `pip install pyspark` gives you
a complete Spark distribution — `spark-class`, `spark-submit`, the jars — not
just Python bindings. You can run a whole cluster from it.

## Two failures worth remembering

**Compose splits a string `command`.** Written as `command: > exec "$(...)"
...`, compose shlex-splits it into arguments, so `bash -lc` received `exec` as
the script and everything else as positional parameters. The container ran
nothing and exited 0 — a crash loop that looks like an application that decided
not to start. A single-element list passes the script as one argument.

**Overriding an image's entrypoint can remove setup you depend on.** The Airflow
image installs pyspark as a *user* install under `/home/airflow/.local`, and its
entrypoint sets `HOME` so that works for arbitrary UIDs. Replacing the
entrypoint dropped that, and Python looked under `/root` and reported
`No module named 'pyspark'` — in an image that obviously has pyspark. Setting
`HOME=/home/airflow` explicitly restores it.

## What standalone does not give you

Standalone is the right choice here — it is one binary, it ships with Spark, and
it demonstrates the driver/executor split honestly. It is also the least capable
cluster manager:

- **No multi-tenancy or queues.** Applications take resources first-come. YARN
  has queues and hierarchical scheduling; Kubernetes has namespaces and quotas.
- **No dynamic allocation by default** (it needs an external shuffle service).
- **No container isolation between applications** — they share the worker's
  environment, which is precisely why one shared image is the sane approach.
- **A single point of failure** unless you run the master in ZooKeeper HA mode.

Real deployments mostly run Spark on Kubernetes (or a managed service:
Databricks, EMR, Dataproc). The topology lessons above transfer unchanged — the
mount becomes object storage, driver reachability becomes a headless Service,
and image parity becomes the pod spec.
