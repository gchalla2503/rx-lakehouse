"""openFDA NDC Directory, loaded from openFDA's bulk download files.

The search API caps `skip` at 25,000 results, so the full directory (~100k+
products) is pulled from the bulk files listed in https://api.fda.gov/download.json.
The `export_date` there acts as a watermark: if it hasn't changed since the last
run, nothing is downloaded. Change detection per product happens downstream
(Snowflake Stream on the raw table / dbt).
"""
from __future__ import annotations

import argparse
import json
import zipfile
from pathlib import Path

import polars as pl

from ingestion.common import download, get_json, new_batch_id, with_load_metadata

DOWNLOAD_INDEX_URL = "https://api.fda.gov/download.json"


def latest_export(index: dict | None = None) -> tuple[str, list[str]]:
    """Return (export_date, [partition file URLs]) for drug/ndc."""
    index = index or get_json(DOWNLOAD_INDEX_URL)
    ndc = index["results"]["drug"]["ndc"]
    return ndc["export_date"], [p["file"] for p in ndc["partitions"]]


def flatten(records: list[dict]) -> pl.DataFrame:
    """Keep the product-level fields the warehouse needs; arrays become '; '-joined strings."""

    def joined(v):
        return "; ".join(v) if isinstance(v, list) else v

    rows = [
        {
            "product_ndc": r.get("product_ndc"),
            "generic_name": r.get("generic_name"),
            "brand_name": r.get("brand_name"),
            "labeler_name": r.get("labeler_name"),
            "dosage_form": r.get("dosage_form"),
            "route": joined(r.get("route")),
            "marketing_category": r.get("marketing_category"),
            "product_type": r.get("product_type"),
            "pharm_class": joined(r.get("pharm_class")),
            "marketing_start_date": r.get("marketing_start_date"),
            "listing_expiration_date": r.get("listing_expiration_date"),
        }
        for r in records
    ]
    return pl.DataFrame(rows, schema={k: pl.Utf8 for k in rows[0]} if rows else None)


def read_partition(zip_path: Path) -> list[dict]:
    with zipfile.ZipFile(zip_path) as zf:
        member = next(n for n in zf.namelist() if n.endswith(".json"))
        return json.loads(zf.read(member))["results"]


def ingest(landing_dir: Path, last_export_date: str | None = None) -> tuple[str, Path | None]:
    """Returns (export_date, parquet path or None if there is nothing new)."""
    export_date, files = latest_export()
    if last_export_date and export_date <= last_export_date:
        return export_date, None
    batch_id = new_batch_id()
    frames = []
    for url in files:
        zip_path = download(url, landing_dir / "openfda" / url.rsplit("/", 1)[-1])
        frames.append(with_load_metadata(flatten(read_partition(zip_path)), zip_path.name, batch_id))
    out = landing_dir / "openfda" / f"openfda_ndc_{export_date}.parquet"
    pl.concat(frames).write_parquet(out, compression="zstd")
    return export_date, out


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--landing", default="data/landing")
    p.add_argument("--since", default=None, help="Skip if export_date <= this value (YYYY-MM-DD)")
    a = p.parse_args()
    print(ingest(Path(a.landing), a.since))
