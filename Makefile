SHELL := /bin/bash

.PHONY: lint test dag-parse dbt-compile

lint:
	ruff check .

test:
	pytest

dag-parse:
	python tests/integration/check_dag_syntax.py

dbt-compile:
	cd dbt && dbt parse
