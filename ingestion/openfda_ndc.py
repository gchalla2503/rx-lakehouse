"""Incremental ingestion of the openFDA NDC directory.

Pulls products updated since the last watermark, writes Parquet to the landing
area, and returns the new watermark. Called from the Airflow DAG.
"""
from __future__ import annotations

import os
from pathlib import Path

import polars as pl
import requests
from tenacity import retry, stop_after_attempt, wait_exponential

BASE_URL = "https://api.fda.gov/drug/ndc.json"
PAGE_SIZE = 1000


@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=2, max=60))
def _get(params: dict) -> dict:
    if key := os.getenv("OPENFDA_API_KEY"):
        params = {**params, "api_key": key}
    resp = requests.get(BASE_URL, params=params, timeout=60)
    resp.raise_for_status()
    return resp.json()


def fetch_since(since_yyyymmdd: str, out_dir: Path) -> Path:
    """TODO: paginate with `skip`/`limit` (or search_after) and filter on a date field."""
    raise NotImplementedError


if __name__ == "__main__":
    fetch_since("20240101", Path("data/raw/openfda"))
