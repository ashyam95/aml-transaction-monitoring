.PHONY: setup test lint docs datagen pipeline timetravel airflow-up airflow-down airflow-test-day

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

datagen:
	PYTHONPATH=src $(PYTHON) -m datagen config/datagen.yaml

# Ephemeral salt per invocation unless AML_MASKING_SALT is set in the
# environment (set a stable one to compare masked values across runs).
pipeline:
	PYTHONPATH=src AML_MASKING_SALT=$${AML_MASKING_SALT:-$$($(PYTHON) -c "import secrets; print(secrets.token_hex(32))")} \
		$(PYTHON) -m pipeline data/raw data/lake

# Point-in-time reconstruction over the Delta history written by `make
# pipeline`. TABLE defaults to gold.sar_candidates; run the pipeline twice to
# have two versions to compare.
timetravel:
	PYTHONPATH=src $(PYTHON) -m pipeline.timetravel data/lake $${TABLE:-gold.sar_candidates}

# --- Orchestration (Airflow 3.3 via Docker Compose) ---
# AIRFLOW_UID must match the host user or mounted-volume writes fail with
# TASK_WRITE_FAILED (the classic Airflow-in-Docker permissions trap).
airflow-up:
	AIRFLOW_UID=$$(id -u) docker compose up -d --build
	@echo "Airflow UI: http://localhost:8080 (local demo auth: any user is admin)"
	@echo "Unpause 'aml_daily_pipeline' to replay the simulated month as a backfill."

airflow-down:
	docker compose down

# Run one simulated day end-to-end inside the container without the scheduler
airflow-test-day:
	AIRFLOW_UID=$$(id -u) docker compose run --rm airflow-scheduler airflow dags test aml_daily_pipeline $${DS:-2026-01-05}
