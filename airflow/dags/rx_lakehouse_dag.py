"""rx-lakehouse orchestration.

Daily run:   openFDA NDC (skipped if the export hasn't changed) + NPPES weekly file (Mondays)
Backfill:    trigger with {"partd_years": [2021, 2022, 2023]} to load Part D years
             (one mapped task per year via dynamic task mapping)
Then:        COPY INTO RAW -> dbt source freshness -> dbt build bronze+silver (tests gate)
             -> dbt build gold + marts. A failing test stops gold from being published.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import Param, TriggerRule, Variable, dag, task
from operators.snowflake_copy import SnowflakeStageCopyOperator

LANDING = Path(os.getenv("RX_LANDING_DIR", "/tmp/rx_landing"))
DBT = f"cd {os.getenv('DBT_PROJECT_DIR', '/usr/local/airflow/include/dbt/rx_lakehouse')} && dbt"

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="rx_lakehouse",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={"partd_years": Param([], type="array", description="Part D data years to (re)load")},
    tags=["portfolio", "medallion", "snowflake", "dbt"],
    doc_md=__doc__,
)
def rx_lakehouse():
    @task
    def partd_years(**context) -> list[int]:
        return [int(y) for y in context["params"]["partd_years"]]

    @task(max_active_tis_per_dagrun=2, execution_timeout=timedelta(hours=2))
    def ingest_partd(year: int) -> str:
        from ingestion.partd_prescribers import ingest_year

        return str(ingest_year(year, LANDING))

    @task
    def ingest_openfda() -> str:
        from ingestion.openfda_ndc import ingest

        export_date, path = ingest(LANDING, Variable.get("openfda_last_export", default=None))
        if path is None:
            return ""
        Variable.set("openfda_last_export", export_date)
        return str(path)

    @task
    def ingest_nppes_weekly(**context) -> str:
        from ingestion.nppes import file_urls, ingest

        run_date = context.get("logical_date") or datetime.now(timezone.utc)  # None for manual runs
        if run_date.weekday() != 0:  # weekly file, load on Mondays
            return ""
        url = file_urls("weekly")[-1]
        if url == Variable.get("nppes_last_file", default=""):
            return ""
        path = ingest(url, LANDING)
        Variable.set("nppes_last_file", url)
        return str(path)

    partd_paths = ingest_partd.expand(year=partd_years())

    load_partd = SnowflakeStageCopyOperator.partial(
        task_id="load_partd", table="RX_LAKEHOUSE.RAW.PARTD_PRESCRIBER_DRUG", stage_prefix="partd"
    ).expand(local_path=partd_paths)
    load_openfda = SnowflakeStageCopyOperator(
        task_id="load_openfda", table="RX_LAKEHOUSE.RAW.OPENFDA_NDC", local_path=ingest_openfda()
    )
    load_nppes = SnowflakeStageCopyOperator(
        task_id="load_nppes", table="RX_LAKEHOUSE.RAW.NPPES_PROVIDER", local_path=ingest_nppes_weekly()
    )

    @task.bash(trigger_rule=TriggerRule.NONE_FAILED)
    def dbt_source_freshness() -> str:
        return f"{DBT} deps && {DBT} source freshness --target snowflake"

    @task.bash
    def dbt_build_silver() -> str:
        # bronze + silver + snapshot, with their tests: failures stop the run here
        return f"{DBT} build --target snowflake --select bronze silver snap_prescriber"

    @task.bash
    def dbt_build_gold() -> str:
        return f"{DBT} build --target snowflake --select gold"

    [load_partd, load_openfda, load_nppes] >> dbt_source_freshness() >> dbt_build_silver() >> dbt_build_gold()


rx_lakehouse()
