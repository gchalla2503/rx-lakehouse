"""Download a year of CMS Part D Prescribers by Provider and Drug and convert to Parquet.

TODO: look up the current per-year download URL on data.cms.gov, stream to disk,
convert CSV -> Parquet with explicit dtypes, and add _source_file/_ingested_at columns.
"""
from pathlib import Path


def download_year(year: int, out_dir: Path) -> Path:
    raise NotImplementedError
