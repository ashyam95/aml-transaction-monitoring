# AML Transaction Monitoring Pipeline

[![tests](https://github.com/ashyam95/aml-transaction-monitoring/actions/workflows/test.yml/badge.svg)](https://github.com/ashyam95/aml-transaction-monitoring/actions/workflows/test.yml)

End-to-end Anti-Money-Laundering monitoring pipeline detecting structuring,
layering, velocity anomalies, and account draining — PySpark · Delta Lake ·
Airflow · dbt/DuckDB · medallion architecture with data quality gates, PII
masking, and audit lineage.

The pipeline runs on **synthetic data from its own seeded generator**, which
injects known AML typologies and known bad data, then writes a sealed
ground-truth answer key — so detection precision/recall and quarantine
behavior are *measured*, not assumed. Design docs:
[data generator](docs/datagen_design.md) ·
[pipeline](docs/pipeline_design.md) · [roadmap](ROADMAP.md).

**Analyst layer:** `make dbt` builds four marts in DuckDB — alerts per rule per
day, enriched SAR candidates, per-account risk rollups, and data-quality by
reason — reading the Delta tables in place with no export step. Account
attributes come from a masked dimension, so no mart ever holds an identifier.

**Reference:** [AML rules](docs/aml_rules.md) (what each rule detects and how
well it measures up) · [governance](docs/governance.md) (classification,
masking, access tiers, retention) ·
[data dictionary](docs/data_dictionary.md) (generated from the schema
contract and PII registry — `make docs`).

**Learning-oriented:** [`docs/concepts/`](docs/concepts/README.md) explains
the data-engineering concepts this repo embodies — medallion architecture,
schema enforcement, storage-vs-compute separation, idempotency,
reproducibility — each grounded in the actual code here.

---

## Prerequisites

| Requirement | Version | Notes |
|---|---|---|
| Python | 3.10 – 3.11 | 3.11 recommended (used in CI) |
| Java (JDK/JRE) | **17** | Spark 3.5 officially supports Java 8/11/17 — use 17 ([Temurin](https://adoptium.net/) recommended). `java -version` must work on your PATH. |
| make | any | drives all workflows |
| Network on first run | — | Spark fetches the Delta Lake jars from Maven Central once (cached in `~/.ivy2`) |

Version pins worth knowing: **PySpark 3.5.x** pairs with **delta-spark 3.3.x**
(Delta 4.x targets Spark 4.x — upgrade tracked in the roadmap backlog).
`numpy`, `pandas`, and `Faker` are pinned *exactly*, because every generated
value comes from them and neither NumPy's `Generator` nor Faker guarantees an
identical stream across releases — an unpinned upgrade would silently change
the dataset while every test stayed green.

Dependencies are split: `requirements-pipeline.txt` is what a machine needs to
*run* the pipeline (Spark, Delta, PyYAML — the Airflow image installs only
this), and `requirements.txt` adds the generator and the tooling on top.

## Setup

```bash
git clone https://github.com/ashyam95/aml-transaction-monitoring.git
cd aml-transaction-monitoring
make setup      # creates .venv, installs all deps, installs pre-commit hooks
```

`make setup` builds an isolated virtualenv in `.venv/` and every `make`
target uses it automatically — you never need to activate it (but
`source .venv/bin/activate` works if you prefer).

> **Why a virtualenv is required, not optional:** PySpark ships as an sdist,
> and the Debian/Ubuntu *system* setuptools carries a patch that breaks its
> build (`AttributeError: install_layout`). A venv brings clean setuptools.

## Run

```bash
make test       # full test suite (datagen + Spark pipeline tests, ~3 min)
make datagen    # generate the synthetic dataset into data/raw/
make pipeline   # Bronze + Silver over data/raw -> Delta tables in data/lake/
make lint       # ruff: fix lint + imports, then format
make docs       # regenerate docs/data_dictionary.md from config metadata
make timetravel # reconstruct a Gold table as it stood at an earlier version
make dbt        # build the analyst marts in DuckDB over the Delta lake
make dbt-docs   # model lineage graph + column docs at localhost:8080
```

`make pipeline` prints a run summary (rows ingested, Silver vs quarantine
split with failure reasons, zero-loss check) and writes a per-run event log
to `data/lake/events.jsonl`. PII masking uses an ephemeral salt per
invocation unless `AML_MASKING_SALT` is set in the environment.

Every run has a `run_id` that tags each event *and* is stamped into every
Delta commit the run makes, so `data/lake/ops/lineage` answers "which run
wrote version N of this table, from which input file" as a query. Run the
pipeline twice, then `make timetravel` to reconstruct the earlier alert list
— see [lineage & time travel](docs/concepts/lineage-and-time-travel.md).

### Orchestrated (Airflow 3.3 + Docker)

```bash
export AML_MASKING_SALT=$(python -c "import secrets; print(secrets.token_hex(32))")
make airflow-up        # builds the image, starts the stack; UI at http://localhost:8080
make airflow-test-day  # run one simulated day end-to-end inside the container
make airflow-down
```

The stack refuses to start without `AML_MASKING_SALT` — deliberately, so the
container path can't quietly mask with a committed default while the policy in
[`docs/governance.md`](docs/governance.md) says the salt is always supplied.

`make airflow-up` also starts a **standalone Spark cluster** (master + worker),
and the Airflow tasks submit to it — `SPARK_MASTER` is what flips
`build_spark` from `local[2]` to cluster mode, with no code change. Master UI at
http://localhost:8081, worker UI at http://localhost:8082. To run in-container
work locally instead, start with `SPARK_MASTER= make airflow-up`. Worker size is
tunable via `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` (defaults 2 / 2g).
See [Spark: local vs cluster](docs/concepts/spark-local-vs-cluster.md) for the
three things that break once executors leave the driver's process.

The `aml_daily_pipeline` DAG runs one dated run per simulated banking day
(logical date = batch_id); unpausing it replays the whole month as an
Airflow backfill with per-day visibility, retries, and run history. The
DAG is thin wiring over the same functions the CLI uses — see
[`docs/concepts/orchestration.md`](docs/concepts/orchestration.md).
Requires Docker; local demo auth (every login is admin) — not a
production configuration.

`make datagen` writes:

```
data/raw/
├── batches/batch_YYYY-MM-DD.csv   # daily transaction batches (pipeline input)
├── accounts.csv, customers.csv    # dimension tables
└── ground_truth/                  # sealed answer key — the pipeline never reads it
    ├── labels.csv                 #   injected AML scenarios + exact parameters
    └── corruptions.csv            #   deliberately damaged rows + how
```

Every generator knob (world size, persona mix, scenario counts, corruption
rates) is documented inline in [`config/datagen.yaml`](config/datagen.yaml).
Same config + same seed → byte-identical data, every run, on any machine.

## Repository layout

```
config/            # datagen knobs, schema contracts (bronze_transactions.json)
docs/              # design docs, AML rule reference, governance, concepts
                   #   data_dictionary.md is generated — `make docs`, guarded by a test
src/datagen/       # synthetic data generator (personas, scenarios, corruptions)
src/pipeline/      # PySpark + Delta pipeline (Bronze → Silver → Gold)
tests/             # pytest suites; pipeline tests generate their own input
ROADMAP.md         # living milestone tracker, updated in the same PR as the work
```

## Development workflow

- **TDD**: no production code without a failing test first. `make test` must
  be green before every push.
- **Lint/format**: ruff (lint + isort-style imports + Black-style formatting)
  runs three ways — auto-fix on commit via pre-commit hooks (installed by
  `make setup`), on demand via `make lint`, and as a CI gate.
- **CI** (`.github/workflows/test.yml`): ruff checks, full test suite, and an
  end-to-end datagen smoke run on every PR.
- **One PR per milestone**, and the PR updates `ROADMAP.md` in the same
  change.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `pip install pyspark` fails with `AttributeError: install_layout` | You're installing with the Debian system Python. Use `make setup` (venv). |
| `JAVA_HOME is not set` / `Unable to locate a Java Runtime` | Install a Java 17 JDK (e.g. Temurin) and ensure `java` is on PATH. |
| First test run hangs ~30s at startup | Normal: one-time Delta jar download from Maven + Spark session startup. |
| Spark tests slow on small machines | The suite uses one shared `local[2]` session (~10s startup, then fast). |
