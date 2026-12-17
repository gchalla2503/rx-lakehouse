"""DAG integrity checks. Run in the `dag-check` CI job, which installs Airflow."""
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow.models.dagbag")  # the repo's airflow/ folder alone is not enough

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "airflow" / "plugins"), str(ROOT)]

from airflow.models.dagbag import DagBag  # noqa: E402


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(ROOT / "airflow" / "dags"), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_gold_runs_only_after_silver_tests(dagbag):
    dag = dagbag.dags["rx_lakehouse"]
    assert "dbt_build_gold" in dag.get_task("dbt_build_silver").downstream_task_ids
    assert dag.default_args["retries"] >= 1


def test_partd_ingestion_is_dynamically_mapped(dagbag):
    task = dagbag.dags["rx_lakehouse"].get_task("ingest_partd")
    assert "MappedOperator" in {cls.__name__ for cls in type(task).__mro__}
