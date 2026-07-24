.PHONY: setup test datagen

setup:
	pip install -r requirements.txt

test:
	pytest -q

datagen:
	python -m datagen config/datagen.yaml
