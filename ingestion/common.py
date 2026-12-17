"""Shared helpers for ingestion: HTTP with retries, streaming downloads, load metadata."""
from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

USER_AGENT = "rx-lakehouse-portfolio/1.0"
TIMEOUT = int(os.getenv("HTTP_TIMEOUT_SECONDS", "120"))

_retry = retry(
    retry=retry_if_exception_type((requests.ConnectionError, requests.Timeout, requests.HTTPError)),
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=2, max=60),
    reraise=True,
)


@_retry
def get_json(url: str, params: dict | None = None) -> dict:
    resp = requests.get(url, params=params, timeout=TIMEOUT, headers={"User-Agent": USER_AGENT})
    resp.raise_for_status()
    return resp.json()


@_retry
def download(url: str, dest: Path, chunk_size: int = 1 << 20) -> Path:
    """Stream a (possibly multi-GB) file to disk without loading it into memory."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=TIMEOUT, headers={"User-Agent": USER_AGENT}) as resp:
        resp.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=chunk_size):
                f.write(chunk)
    tmp.replace(dest)
    return dest


def new_batch_id() -> str:
    return uuid.uuid4().hex


def with_load_metadata(df: pl.LazyFrame | pl.DataFrame, source_file: str, batch_id: str):
    """Add the standard bronze lineage columns to every landed file."""
    return df.with_columns(
        pl.lit(source_file).alias("_source_file"),
        pl.lit(batch_id).alias("_batch_id"),
        pl.lit(datetime.now(timezone.utc).replace(tzinfo=None)).alias("_ingested_at"),
    )


def snake_case_columns(df):
    """'Provider First Name' / 'Prscrbr_NPI' -> 'provider_first_name' / 'prscrbr_npi'."""
    def norm(c: str) -> str:
        out = "".join(ch.lower() if ch.isalnum() else "_" for ch in c)
        while "__" in out:
            out = out.replace("__", "_")
        return out.strip("_")

    return df.rename({c: norm(c) for c in df.collect_schema().names()})
