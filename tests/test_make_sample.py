import csv

from ingestion.make_sample import make_sample


def test_sample_is_deterministic(tmp_path):
    make_sample(tmp_path / "a")
    make_sample(tmp_path / "b")
    assert (tmp_path / "a" / "partd_prescriber_drug.csv").read_text() == (
        tmp_path / "b" / "partd_prescriber_drug.csv"
    ).read_text()


def test_sample_has_expected_columns(tmp_path):
    make_sample(tmp_path)
    with (tmp_path / "nppes_provider.csv").open() as f:
        header = next(csv.reader(f))
    assert header[:2] == ["npi", "entity_type_code"]
