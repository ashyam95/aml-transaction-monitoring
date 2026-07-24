.PHONY: setup test lint datagen pipeline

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

datagen:
	PYTHONPATH=src $(PYTHON) -m datagen config/datagen.yaml

# Ephemeral salt per invocation unless AML_MASKING_SALT is set in the
# environment (set a stable one to compare masked values across runs).
pipeline:
	PYTHONPATH=src AML_MASKING_SALT=$${AML_MASKING_SALT:-$$($(PYTHON) -c "import secrets; print(secrets.token_hex(32))")} \
		$(PYTHON) -m pipeline data/raw data/lake
