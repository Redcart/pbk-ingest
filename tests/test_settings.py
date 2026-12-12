import pytest
from pydantic import ValidationError

from src.settings import ExtractSettings, LoadSettings

REQUIRED = {
    "GCP_PROJECT_ID": "p",
    "GCS_BUCKET": "b",
    "PUBSUB_TOPIC": "t",
    "API_MASTER_URL": "u",
}


# autouse=True => fixture is launched before each test
@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in [*REQUIRED, "MAX_CONCURRENT_REQUESTS", "BQ_DATASET"]:
        # If the environment variable is not present no error raised
        monkeypatch.delenv(name, raising=False)


def test_extract_reads_env_and_applies_defaults(monkeypatch):
    for key, value in REQUIRED.items():
        monkeypatch.setenv(key, value)
    settings = ExtractSettings()
    assert settings.gcs_bucket == "b"
    assert settings.max_concurrent_requests == 10
    assert settings.request_timeout_seconds == 30


def test_extract_env_overrides_default(monkeypatch):
    for key, value in REQUIRED.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("MAX_CONCURRENT_REQUESTS", "25")
    assert ExtractSettings().max_concurrent_requests == 25


def test_extract_rejects_non_numeric_value(monkeypatch):
    for key, value in REQUIRED.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("MAX_CONCURRENT_REQUESTS", "many")
    with pytest.raises(ValidationError):
        ExtractSettings()


def test_extract_reports_all_missing_variables_at_once():
    with pytest.raises(ValidationError) as error:
        ExtractSettings()
    assert {e["loc"][0] for e in error.value.errors()} == {
        name.lower() for name in REQUIRED
    }


def test_load_applies_defaults(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "p")
    settings = LoadSettings()
    assert settings.bq_dataset == "bronze"
    assert settings.bq_table == "publibike_snapshots"


def test_load_missing_variable_fails_fast():
    with pytest.raises(ValidationError):
        LoadSettings()
