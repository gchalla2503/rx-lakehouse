import json
import zipfile

import polars as pl
import pytest

from ingestion import nppes, openfda_ndc, partd_prescribers
from ingestion.common import snake_case_columns


def test_snake_case_columns():
    df = pl.DataFrame({"Prscrbr_NPI": ["1"], "Provider First Name": ["A"]})
    assert snake_case_columns(df).columns == ["prscrbr_npi", "provider_first_name"]


# ---------- Part D ----------
CATALOG = {
    "dataset": [
        {"title": "Something else", "distribution": []},
        {
            "title": "Medicare Part D Prescribers - by Provider and Drug",
            "distribution": [
                {"format": "API", "accessURL": "https://x/api", "temporal": "2023-01-01/2023-12-31"},
                {"mediaType": "text/csv", "downloadURL": "https://x/2022.csv", "temporal": "2022-01-01/2022-12-31"},
                {"mediaType": "text/csv", "downloadURL": "https://x/2023.csv", "temporal": "2023-01-01/2023-12-31"},
            ],
        },
    ]
}


def test_resolve_download_url_picks_csv_for_year():
    assert partd_prescribers.resolve_download_url(2023, CATALOG) == "https://x/2023.csv"


def test_resolve_download_url_missing_year():
    with pytest.raises(LookupError):
        partd_prescribers.resolve_download_url(2001, CATALOG)


def test_partd_csv_to_parquet_keeps_npi_as_string(tmp_path):
    csv = tmp_path / "partd.csv"
    csv.write_text(
        "Prscrbr_NPI,Prscrbr_State_FIPS,Brnd_Name,Gnrc_Name,Tot_Clms,Tot_30day_Fills,Tot_Day_Suply,Tot_Drug_Cst,Tot_Benes\n"
        "0123456789,06,Lipitor,Atorvastatin,12,14.5,420,1234.56,11\n"
    )
    out = partd_prescribers.csv_to_parquet(csv, tmp_path / "out.parquet", 2023, "b1")
    df = pl.read_parquet(out)
    assert df["prscrbr_npi"][0] == "0123456789"
    assert df["prscrbr_state_fips"][0] == "06"
    assert df["data_year"][0] == 2023
    assert {"_source_file", "_batch_id", "_ingested_at"} <= set(df.columns)


# ---------- NPPES ----------
def _nppes_csv(path):
    header = list(nppes.COLUMNS) + [
        "Healthcare Provider Taxonomy Code_1", "Healthcare Provider Primary Taxonomy Switch_1",
        "Healthcare Provider Taxonomy Code_2", "Healthcare Provider Primary Taxonomy Switch_2",
    ]
    rows = [
        ["1111111111", "1", "", "Smith", "Ann", "MD", "Austin", "TX", "78701", "01/02/2024", "",
         "207Q00000X", "N", "207RC0000X", "Y"],
        ["2222222222", "1", "", "Lee", "Bo", "NP", "Boston", "MA", "02108", "03/04/2024", "",
         "363L00000X", "", "", ""],
    ]
    lines = [",".join(f'"{h}"' for h in header)] + [",".join(f'"{v}"' for v in r) for r in rows]
    path.write_text("\n".join(lines) + "\n")


def test_nppes_primary_taxonomy_uses_switch_then_falls_back(tmp_path):
    csv = tmp_path / "npidata_pfile_20240101-20240107.csv"
    _nppes_csv(csv)
    df = nppes.transform(csv, "weekly.zip", "b1").collect().sort("npi")
    assert df["primary_taxonomy_code"].to_list() == ["207RC0000X", "363L00000X"]
    assert df["practice_state"].to_list() == ["TX", "MA"]


def test_nppes_finds_data_csv_not_header(tmp_path):
    z = tmp_path / "n.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("npidata_pfile_20240101-20240107_fileheader.csv", "x")
        zf.writestr("npidata_pfile_20240101-20240107.csv", "x")
        zf.writestr("othername_pfile.csv", "x")
    with zipfile.ZipFile(z) as zf:
        assert nppes._find_data_csv(zf) == "npidata_pfile_20240101-20240107.csv"


# ---------- openFDA ----------
INDEX = {"results": {"drug": {"ndc": {"export_date": "2026-12-15", "partitions": [{"file": "https://x/ndc-0001.json.zip"}]}}}}


def test_latest_export():
    assert openfda_ndc.latest_export(INDEX) == ("2026-12-15", ["https://x/ndc-0001.json.zip"])


def test_read_and_flatten_partition(tmp_path):
    z = tmp_path / "ndc.json.zip"
    payload = {"results": [{"product_ndc": "0002-1433", "generic_name": "dulaglutide", "brand_name": "Trulicity",
                            "route": ["SUBCUTANEOUS"], "pharm_class": ["GLP-1 Agonist [EPC]", "x [MoA]"]}]}
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("drug-ndc-0001-of-0001.json", json.dumps(payload))
    df = openfda_ndc.flatten(openfda_ndc.read_partition(z))
    assert df["pharm_class"][0] == "GLP-1 Agonist [EPC]; x [MoA]"
    assert df["route"][0] == "SUBCUTANEOUS"


def test_ingest_skips_when_export_unchanged(monkeypatch, tmp_path):
    monkeypatch.setattr(openfda_ndc, "get_json", lambda *a, **k: INDEX)
    assert openfda_ndc.ingest(tmp_path, last_export_date="2026-12-15") == ("2026-12-15", None)


def test_nppes_file_urls_splits_weekly_and_monthly():
    html = (
        '<a href="./NPPES_Data_Dissemination_December_2026.zip">Full</a>'
        '<a href="NPPES_Data_Dissemination_120126_120726_Weekly.zip">W1</a>'
        '<a href="https://download.cms.gov/nppes/NPPES_Data_Dissemination_120826_121426_Weekly.zip">W2</a>'
    )
    weekly = nppes.file_urls("weekly", html)
    assert weekly[-1].endswith("120826_121426_Weekly.zip")
    assert len(weekly) == 2
    assert nppes.file_urls("monthly", html) == [
        "https://download.cms.gov/nppes/NPPES_Data_Dissemination_December_2026.zip"
    ]
