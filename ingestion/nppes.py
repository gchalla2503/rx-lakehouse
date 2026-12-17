"""Load the NPPES monthly full file or weekly incremental file.

TODO: download the zip, keep only needed columns (NPI, entity type, names,
taxonomy codes, practice address, last update date), write Parquet.
"""
from pathlib import Path


def load_file(kind: str, out_dir: Path) -> Path:  # kind: "monthly" | "weekly"
    raise NotImplementedError
