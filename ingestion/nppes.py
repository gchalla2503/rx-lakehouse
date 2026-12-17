"""NPPES NPI Registry: monthly full replacement file or weekly incremental file.

The zip contains `npidata_pfile_*.csv` (330+ columns). We keep only the columns the
warehouse needs and derive the primary taxonomy from the 15 taxonomy/switch pairs.
History (address or specialty changes) is captured downstream as SCD Type 2 by a dbt snapshot.
"""
from __future__ import annotations

import argparse
import re
import zipfile
from pathlib import Path

import polars as pl

from ingestion.common import TIMEOUT, USER_AGENT, download, new_batch_id, with_load_metadata

FILES_PAGE = "https://download.cms.gov/nppes/NPI_Files.html"

TAXONOMY_SLOTS = range(1, 16)

COLUMNS = {
    "NPI": "npi",
    "Entity Type Code": "entity_type_code",
    "Provider Organization Name (Legal Business Name)": "organization_name",
    "Provider Last Name (Legal Name)": "last_name",
    "Provider First Name": "first_name",
    "Provider Credential Text": "credential",
    "Provider Business Practice Location Address City Name": "practice_city",
    "Provider Business Practice Location Address State Name": "practice_state",
    "Provider Business Practice Location Address Postal Code": "practice_zip",
    "Last Update Date": "last_update_date",
    "NPI Deactivation Date": "deactivation_date",
}


def file_urls(kind: str, html: str | None = None) -> list[str]:
    """List NPPES file URLs of one kind ("weekly" or "monthly") from the CMS downloads page, newest last."""
    if html is None:
        import requests

        html = requests.get(FILES_PAGE, timeout=TIMEOUT, headers={"User-Agent": USER_AGENT}).text
    links = re.findall(r'href="([^"]*NPPES_Data_Dissemination[^"]+\.zip)"', html, flags=re.IGNORECASE)
    links = [link if link.startswith("http") else "https://download.cms.gov/nppes/" + link.lstrip("./") for link in links]
    weekly = [u for u in links if "weekly" in u.lower()]
    picked = weekly if kind == "weekly" else [u for u in links if u not in weekly]
    return sorted(set(picked), key=links.index)


def _find_data_csv(zf: zipfile.ZipFile) -> str:
    for name in zf.namelist():
        base = name.rsplit("/", 1)[-1].lower()
        if base.startswith("npidata_pfile") and base.endswith(".csv") and "fileheader" not in base:
            return name
    raise FileNotFoundError("npidata_pfile_*.csv not found in NPPES zip")


def transform(csv_path: Path, source_file: str, batch_id: str) -> pl.LazyFrame:
    tax_cols = [f"Healthcare Provider Taxonomy Code_{i}" for i in TAXONOMY_SLOTS]
    switch_cols = [f"Healthcare Provider Primary Taxonomy Switch_{i}" for i in TAXONOMY_SLOTS]
    lf = pl.scan_csv(csv_path, infer_schema=False)  # everything as string; typing happens in dbt
    present = set(lf.collect_schema().names())
    tax_cols = [c for c in tax_cols if c in present]
    switch_cols = [c for c in switch_cols if c in present]

    primary = pl.lit(None, dtype=pl.Utf8)
    for tax, sw in reversed(list(zip(tax_cols, switch_cols, strict=True))):
        primary = pl.when(pl.col(sw) == "Y").then(pl.col(tax)).otherwise(primary)
    primary = pl.coalesce(primary, pl.col(tax_cols[0]) if tax_cols else pl.lit(None, dtype=pl.Utf8))

    lf = lf.select(
        *[pl.col(src).alias(dst) for src, dst in COLUMNS.items() if src in present],
        primary.alias("primary_taxonomy_code"),
    )
    return with_load_metadata(lf, source_file, batch_id)


def ingest(url: str, landing_dir: Path) -> Path:
    zip_path = download(url, landing_dir / "nppes" / url.rsplit("/", 1)[-1])
    out_dir = landing_dir / "nppes"
    with zipfile.ZipFile(zip_path) as zf:
        member = _find_data_csv(zf)
        csv_path = Path(zf.extract(member, out_dir))
    out = out_dir / (zip_path.stem + ".parquet")
    transform(csv_path, zip_path.name, new_batch_id()).sink_parquet(out, compression="zstd")
    return out


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Download one NPPES monthly or weekly file")
    p.add_argument("--url", help="File URL; defaults to the latest weekly file on the CMS downloads page")
    p.add_argument("--landing", default="data/landing")
    a = p.parse_args()
    print(ingest(a.url or file_urls("weekly")[-1], Path(a.landing)))
