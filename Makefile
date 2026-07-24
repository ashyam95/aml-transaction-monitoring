.PHONY: setup test lint datagen

# Use the project venv when it exists (see requirements.txt for why a venv
# is required locally); CI installs into the runner's Python directly.
PYTHON ?= $(shell [ -x .venv/bin/python ] && echo .venv/bin/python || echo python3)

setup:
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
	$(PYTHON) -m datagen config/datagen.yaml
