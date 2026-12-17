.PHONY: setup sample-data dbt-local dbt-snowflake airflow-prepare airflow-up test lint

setup:
	python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
	cd dbt/rx_lakehouse && dbt deps

sample-data:
	python -m ingestion.make_sample

dbt-local:
	cd dbt/rx_lakehouse && dbt seed --target duckdb && dbt build --target duckdb

dbt-snowflake:
	cd dbt/rx_lakehouse && dbt build --target snowflake

airflow-prepare:
	rm -rf airflow/include/ingestion airflow/include/dbt
	cp -r ingestion airflow/include/ingestion
	mkdir -p airflow/include/dbt && cp -r dbt/rx_lakehouse airflow/include/dbt/rx_lakehouse

airflow-up: airflow-prepare
	cd airflow && astro dev start

test:
	pytest -q tests

lint:
	ruff check . && sqlfluff lint dbt/rx_lakehouse/models
