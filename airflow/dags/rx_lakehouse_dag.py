"""Daily orchestration for rx-lakehouse.

ingest (dynamic task mapping per source/year) -> load bronze -> dbt build silver
-> dbt test -> dbt build gold -> publish
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task

DEFAULT_ARGS = {"retries": 2, "retry_delay": timedelta(minutes=5)}


@dag(
    schedule="@daily",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["portfolio", "medallion"],
)
def rx_lakehouse():
    @task
    def partd_years() -> list[int]:
        return [2021, 2022, 2023]

    @task
    def ingest_partd(year: int) -> str:
        # from ingestion.partd_prescribers import download_year
        return f"partd/{year}"

    @task
    def ingest_nppes() -> str:
        return "nppes/weekly"

    @task
    def ingest_openfda() -> str:
        return "openfda/ndc"

    @task
    def load_bronze(paths: list[str]) -> None:
        # TODO: PUT to stage + COPY INTO bronze tables (or custom SnowflakeCopyOperator)
        ...

    @task.bash
    def dbt_silver() -> str:
        return "cd /usr/local/airflow/dbt/rx_lakehouse && dbt build --select silver+ --exclude gold"

    @task.bash
    def dbt_gold() -> str:
        return "cd /usr/local/airflow/dbt/rx_lakehouse && dbt build --select gold"

    partd = ingest_partd.expand(year=partd_years())
    landed = [partd, ingest_nppes(), ingest_openfda()]
    load_bronze(landed) >> dbt_silver() >> dbt_gold()


rx_lakehouse()
