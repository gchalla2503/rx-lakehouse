from ingestion import openfda_ndc


def test_base_url():
    assert openfda_ndc.BASE_URL.startswith("https://api.fda.gov/")

# TODO: mock requests and test pagination, retries and watermark handling.
