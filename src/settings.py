from pydantic_settings import BaseSettings


# Case insensitivity (by default)
# Raise a validation report on every problem at once
# Convert automatically as string
class ExtractSettings(BaseSettings):
    """Extract from PBK public API (Cloud Run Job) configuration."""

    gcp_project_id: str
    gcs_bucket: str
    pubsub_topic: str
    api_master_url: str
    gcs_output_path_template: str = "stations/raw_data/{date}/{time}/data.json"
    max_concurrent_requests: int = 10
    request_timeout_seconds: int = 30


class LoadSettings(BaseSettings):
    """Load from GCS to BQ (Cloud Function) configuration."""

    gcp_project_id: str
    bq_dataset: str = "bronze"
    bq_table: str = "publibike_snapshots"
