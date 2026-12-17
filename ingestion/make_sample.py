"""Create a small, deterministic sample dataset as dbt seeds for local runs and CI.

The CSVs have the same columns the ingestion jobs land in the RAW schema
(snake_cased source columns + data_year + load metadata), so the whole
bronze -> silver -> gold build runs on DuckDB without downloading CMS/FDA files.
Includes deliberate edge cases: a duplicate reload, a prescriber who moved
(two NPPES versions), and brand drugs with generic equivalents.
"""
from __future__ import annotations

import argparse
import csv
import random
from pathlib import Path

# (generic, brand) — brand == generic means a generic product, as in the CMS file.
DRUGS = [
    ("Atorvastatin Calcium", "Atorvastatin Calcium"),
    ("Atorvastatin Calcium", "Lipitor"),
    ("Metformin HCl", "Metformin HCl"),
    ("Apixaban", "Eliquis"),
    ("Lisinopril", "Lisinopril"),
    ("Lisinopril", "Zestril"),
    ("Semaglutide", "Ozempic"),
    ("Levothyroxine Sodium", "Levothyroxine Sodium"),
    ("Levothyroxine Sodium", "Synthroid"),
]
NDC = {  # openFDA product rows (generic_name, brand_name, pharm_class)
    "Atorvastatin Calcium": "HMG-CoA Reductase Inhibitor [EPC]",
    "Metformin HCl": "Biguanide [EPC]",
    "Apixaban": "Factor Xa Inhibitor [EPC]",
    "Lisinopril": "Angiotensin Converting Enzyme Inhibitor [EPC]",
    "Semaglutide": "GLP-1 Receptor Agonist [EPC]",
    "Levothyroxine Sodium": "l-Thyroxine [EPC]",
}
PLACES = [("Austin", "TX", "48"), ("Boston", "MA", "25"), ("Fresno", "CA", "06"), ("Albany", "NY", "36")]
SPECIALTIES = ["Cardiology", "Family Practice", "Internal Medicine", "Endocrinology", "Nurse Practitioner"]
TAXONOMY = {"Cardiology": "207RC0000X", "Family Practice": "207Q00000X", "Internal Medicine": "207R00000X",
            "Endocrinology": "207RE0101X", "Nurse Practitioner": "363L00000X"}
YEARS = (2022, 2023)


def _write(path: Path, header: list[str], rows: list[list]) -> None:
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def make_sample(out: Path, n_prescribers: int = 60, seed: int = 42) -> None:
    rng = random.Random(seed)
    out.mkdir(parents=True, exist_ok=True)
    prescribers = []
    for i in range(n_prescribers):
        city, state, fips = rng.choice(PLACES)
        prescribers.append({"npi": str(1003000000 + i), "last": f"Lastname{i}", "first": f"First{i}",
                            "city": city, "state": state, "fips": fips, "spec": rng.choice(SPECIALTIES)})

    partd_header = ["prscrbr_npi", "prscrbr_last_org_name", "prscrbr_first_name", "prscrbr_city",
                    "prscrbr_state_abrvtn", "prscrbr_state_fips", "prscrbr_type", "prscrbr_type_src",
                    "brnd_name", "gnrc_name", "tot_clms", "tot_30day_fills", "tot_day_suply",
                    "tot_drug_cst", "tot_benes", "data_year", "_source_file", "_batch_id", "_ingested_at"]
    partd = []
    for p in prescribers:
        for year in YEARS:
            for generic, brand in rng.sample(DRUGS, 4):
                claims = rng.randint(11, 400)
                unit = rng.uniform(4, 30) if generic == brand else rng.uniform(150, 900)
                partd.append([p["npi"], p["last"], p["first"], p["city"], p["state"], p["fips"], p["spec"], "S",
                              brand, generic, claims, round(claims * 1.4, 1), claims * 30,
                              round(claims * unit, 2), "" if claims < 20 else max(11, claims // 3),
                              year, f"partd_prescriber_drug_{year}.parquet", f"batch{year}",
                              f"{year + 2}-05-01 00:00:00"])
    partd.append(list(partd[0][:-2]) + ["batch-reload", "2025-05-02 00:00:00"])  # duplicate reload
    _write(out / "partd_prescriber_drug.csv", partd_header, partd)

    nppes_header = ["npi", "entity_type_code", "organization_name", "last_name", "first_name", "credential",
                    "practice_city", "practice_state", "practice_zip", "last_update_date", "deactivation_date",
                    "primary_taxonomy_code", "_source_file", "_batch_id", "_ingested_at"]
    nppes = [[p["npi"], "1", "", p["last"], p["first"], "MD", p["city"], p["state"],
              f"{rng.randint(10000, 99999)}", "01/15/2024", "", TAXONOMY[p["spec"]],
              "NPPES_Data_Dissemination_January_2024.zip", "nppes1", "2024-02-01 00:00:00"]
             for p in prescribers]
    _write(out / "nppes_provider.csv", nppes_header, nppes)

    ndc_header = ["product_ndc", "generic_name", "brand_name", "labeler_name", "dosage_form", "route",
                  "marketing_category", "product_type", "pharm_class", "marketing_start_date",
                  "listing_expiration_date", "_source_file", "_batch_id", "_ingested_at"]
    ndc = [[f"{50000 + i:05d}-{100 + i:03d}", g.upper(), b.upper(), "Sample Labs", "TABLET", "ORAL",
            "ANDA" if g == b else "NDA", "HUMAN PRESCRIPTION DRUG", NDC[g], "20100101", "20271231",
            "drug-ndc-0001-of-0001.json.zip", "fda1", "2026-12-15 00:00:00"]
           for i, (g, b) in enumerate(DRUGS)]
    _write(out / "openfda_ndc.csv", ndc_header, ndc)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="dbt/rx_lakehouse/seeds")
    args = p.parse_args()
    make_sample(Path(args.out))
    print(f"Sample data written to {args.out}")
