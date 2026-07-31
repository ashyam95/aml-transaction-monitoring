.PHONY: setup test lint docs datagen pipeline stream bench timetravel dbt dbt-docs airflow-up airflow-down airflow-test-day

# Use the project venv when it exists (see requirements.txt for why a venv
# is required locally); CI installs into the runner's Python directly.
PYTHON ?= $(shell [ -x .venv/bin/python ] && echo .venv/bin/python || echo python3)

setup:
	@command -v java >/dev/null || { echo "ERROR: Java not found. Spark 3.5 needs Java 17 (https://adoptium.net)"; exit 1; }
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip setuptools wheel
	.venv/bin/pip install -r requirements.txt
	.venv/bin/pre-commit install || true

test:
	$(PYTHON) -m pytest -q

lint:
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

# Regenerate docs/data_dictionary.md from the schema contract, PII registry,
# and detection config. A test fails if the checked-in copy is stale.
docs:
	PYTHONPATH=src $(PYTHON) -m pipeline.catalog

# CONFIG selects the world size: the default ~50k-row dataset, or
# config/datagen.stress.yaml for ~2.2M rows (see that file for the cost).
datagen:
	PYTHONPATH=src $(PYTHON) -m datagen $${CONFIG:-config/datagen.yaml}

# Ephemeral salt per invocation unless AML_MASKING_SALT is set in the
# environment (set a stable one to compare masked values across runs).
pipeline:
	PYTHONPATH=src AML_MASKING_SALT=$${AML_MASKING_SALT:-$$($(PYTHON) -c "import secrets; print(secrets.token_hex(32))")} \
		$(PYTHON) -m pipeline data/raw data/lake

# Watch a Structured Streaming ingest: batch files are replayed into a landing
# directory while a streaming query consumes them. DAYS/DELAY control the feed.
# Needs `make datagen` first. Writes to data/lake_stream, wiped on each run.
stream:
	PYTHONPATH=src $(PYTHON) -m pipeline.stream_demo data/raw data/lake_stream \
		--days $${DAYS:-5} --delay $${DELAY:-0.5}

# Performance experiments over the stress lake, measured from Spark's own
# event log rather than the UI. Needs the stress dataset built first:
#   make datagen CONFIG=config/datagen.stress.yaml
#   PYTHONPATH=src $(PYTHON) -m pipeline data/raw_stress data/lake_stress
# Every variant runs as its own Spark application, so this takes a few minutes.
# LAKE/RAW override the inputs; SPARK_MASTER sends it to the cluster.
bench:
	PYTHONPATH=src $(PYTHON) -m bench $${LAKE:-data/lake_stress} $${RAW:-data/raw_stress}

# Point-in-time reconstruction over the Delta history written by `make
# pipeline`. TABLE defaults to gold.sar_candidates; run the pipeline twice to
# have two versions to compare.
timetravel:
	PYTHONPATH=src $(PYTHON) -m pipeline.timetravel data/lake $${TABLE:-gold.sar_candidates}

# Build the analyst marts in DuckDB over the Delta lake (needs `make pipeline`
# first). The profile lives in dbt/, so no ~/.dbt setup is required.
dbt:
	@mkdir -p $$(dirname $${AML_DUCKDB_PATH:-data/lake/marts/aml.duckdb})
	AML_LAKE_DIR=$${AML_LAKE_DIR:-data/lake} DBT_PROFILES_DIR=dbt \
		$(PYTHON) -m dbt.cli.main build --project-dir dbt

# Model-level lineage graph + column docs, served at http://localhost:8080
dbt-docs:
	@mkdir -p $$(dirname $${AML_DUCKDB_PATH:-data/lake/marts/aml.duckdb})
	AML_LAKE_DIR=$${AML_LAKE_DIR:-data/lake} DBT_PROFILES_DIR=dbt \
		$(PYTHON) -m dbt.cli.main docs generate --project-dir dbt
	AML_LAKE_DIR=$${AML_LAKE_DIR:-data/lake} DBT_PROFILES_DIR=dbt \
		$(PYTHON) -m dbt.cli.main docs serve --project-dir dbt

# --- Orchestration (Airflow 3.3 via Docker Compose) ---
# AIRFLOW_UID must match the host user or mounted-volume writes fail with
# TASK_WRITE_FAILED (the classic Airflow-in-Docker permissions trap).
# The masking salt is never defaulted (see docker-compose.yaml); fail here with
# a usable message rather than inside a task run.
define require_salt
	@[ -n "$$AML_MASKING_SALT" ] || { \
		echo 'ERROR: AML_MASKING_SALT is not set. Generate one, then re-run:'; \
		echo '  export AML_MASKING_SALT=$$(python3 -c "import secrets; print(secrets.token_hex(32))")'; \
		exit 1; }
endef

airflow-up:
	$(require_salt)
	AIRFLOW_UID=$$(id -u) docker compose up -d --build
	@echo "Airflow UI: http://localhost:8080 (local demo auth: any user is admin)"
	@echo "Unpause 'aml_daily_pipeline' to replay the simulated month as a backfill."

airflow-down:
	docker compose down

# Run one simulated day end-to-end inside the container without the scheduler
airflow-test-day:
	$(require_salt)
	AIRFLOW_UID=$$(id -u) docker compose run --rm airflow-scheduler airflow dags test aml_daily_pipeline $${DS:-2026-01-05}
