"""Create a small, deterministic sample dataset as dbt seeds for local runs and CI.

Writes CSVs shaped like the raw source tables into the dbt seeds folder. `dbt seed`
loads them into the RAW schema, so the whole bronze -> silver -> gold build runs
on DuckDB without downloading the real CMS/FDA files.
"""
from __future__ import annotations

import argparse
import csv
import random
from pathlib import Path

DRUGS = [
    ("atorvastatin", "atorvastatin"),
    ("atorvastatin", "lipitor"),
    ("metformin", "metformin"),
    ("apixaban", "eliquis"),
    ("lisinopril", "lisinopril"),
    ("semaglutide", "ozempic"),
]
STATES = ["TX", "MA", "CA", "NY", "FL"]
TAXONOMIES = ["Cardiology", "Family Medicine", "Internal Medicine", "Endocrinology"]
INGESTED_AT = "2024-06-01 00:00:00"


def _write(path: Path, header: list[str], rows: list[list]) -> None:
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def make_sample(out: Path, n_prescribers: int = 50, seed: int = 42) -> None:
    rng = random.Random(seed)
    out.mkdir(parents=True, exist_ok=True)
    npis = [str(1000000000 + i) for i in range(n_prescribers)]

    _write(
        out / "partd_prescriber_drug.csv",
        ["prscrbr_npi", "gnrc_name", "brnd_name", "data_year", "tot_clms", "tot_30day_fills",
         "tot_drug_cst", "tot_benes", "_source_file", "_ingested_at"],
        [
            [npi, g, b, year, claims, round(claims * 1.3, 2), round(claims * rng.uniform(5, 400), 2),
             max(11, claims // 3), f"partd_{year}.csv", INGESTED_AT]
            for npi in npis
            for year in (2022, 2023)
            for g, b in rng.sample(DRUGS, 3)
            for claims in [rng.randint(11, 500)]
        ],
    )
    _write(
        out / "nppes_provider.csv",
        ["npi", "provider_name", "primary_taxonomy", "practice_state", "practice_zip", "_ingested_at"],
        [
            [npi, f"Provider {i}", rng.choice(TAXONOMIES), rng.choice(STATES), f"{rng.randint(10000, 99999)}",
             INGESTED_AT]
            for i, npi in enumerate(npis)
        ],
    )
    _write(
        out / "openfda_ndc.csv",
        ["product_ndc", "generic_name", "brand_name", "labeler_name", "pharm_class", "_ingested_at"],
        [[f"{1000 + i}-{100 + i}", g, b, "Sample Labs", "", INGESTED_AT] for i, (g, b) in enumerate(DRUGS)],
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="dbt/rx_lakehouse/seeds")
    args = p.parse_args()
    make_sample(Path(args.out))
    print(f"Sample data written to {args.out}")
