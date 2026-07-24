.PHONY: setup test lint datagen

setup:
	pip install -r requirements.txt
	pre-commit install || true

test:
	pytest -q

lint:
	ruff check --fix .

datagen:
	python -m datagen config/datagen.yaml
