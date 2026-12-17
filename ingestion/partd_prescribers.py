"""CMS Medicare Part D Prescribers - by Provider and Drug.

One CSV per data year (~25M rows, several GB). The download URL for each year is
resolved from the CMS DCAT catalog (data.cms.gov/data.json) instead of being
hard-coded, because CMS republishes files under new URLs every release.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

from ingestion.common import download, get_json, new_batch_id, snake_case_columns, with_load_metadata

CATALOG_URL = "https://data.cms.gov/data.json"
DATASET_TITLE = "Medicare Part D Prescribers - by Provider and Drug"

# Explicit dtypes: NPIs and FIPS codes must stay strings (leading zeros), measures numeric.
DTYPES = {
    "Prscrbr_NPI": pl.Utf8,
    "Prscrbr_State_FIPS": pl.Utf8,
    "Tot_Clms": pl.Int64,
    "Tot_30day_Fills": pl.Float64,
    "Tot_Day_Suply": pl.Int64,
    "Tot_Drug_Cst": pl.Float64,
    "Tot_Benes": pl.Int64,
}


def resolve_download_url(year: int, catalog: dict | None = None) -> str:
    """Find the CSV distribution for `year` in the CMS DCAT catalog."""
    catalog = catalog or get_json(CATALOG_URL)
    for ds in catalog.get("dataset", []):
        if ds.get("title", "").strip() != DATASET_TITLE:
            continue
        for dist in ds.get("distribution", []):
            url = dist.get("downloadURL", "")
            is_csv = dist.get("mediaType") == "text/csv" or url.lower().endswith(".csv")
            if is_csv and str(dist.get("temporal", "")).startswith(f"{year}-"):
                return url
    raise LookupError(f"No CSV distribution for '{DATASET_TITLE}' year {year} in the CMS catalog")


def csv_to_parquet(csv_path: Path, out_path: Path, year: int, batch_id: str) -> Path:
    """Stream CSV -> Parquet with typed columns and lineage metadata (constant memory)."""
    lf = pl.scan_csv(csv_path, schema_overrides=DTYPES, infer_schema_length=10_000)
    lf = snake_case_columns(lf).with_columns(pl.lit(year).alias("data_year"))
    lf = with_load_metadata(lf, csv_path.name, batch_id)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    lf.sink_parquet(out_path, compression="zstd")
    return out_path


def ingest_year(year: int, landing_dir: Path) -> Path:
    url = resolve_download_url(year)
    csv_path = download(url, landing_dir / "partd" / f"partd_prescriber_drug_{year}.csv")
    return csv_to_parquet(csv_path, landing_dir / "partd" / f"partd_prescriber_drug_{year}.parquet", year, new_batch_id())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--landing", default="data/landing")
    a = p.parse_args()
    print(ingest_year(a.year, Path(a.landing)))
