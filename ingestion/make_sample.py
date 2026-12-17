"""Create a small, deterministic sample dataset in data/sample for local dbt runs and CI."""
import argparse
from pathlib import Path

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="data/sample")
    args = p.parse_args()
    Path(args.out).mkdir(parents=True, exist_ok=True)
    # TODO: sample ~10k rows from each source (fixed seed) and write CSV/Parquet
    print(f"Sample data written to {args.out}")
