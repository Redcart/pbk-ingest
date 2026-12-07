import base64
import logging
import sys

import functions_framework
from cloudevents.http import CloudEvent

from src.load import Load
from src.settings import LoadSettings

# at import time: the deployed function never runs __main__, and Python's root logger drops INFO
logging.basicConfig(stream=sys.stdout, level=logging.INFO, force=True)
logger = logging.getLogger(__name__)


def load_snapshot(gcs_uri: str) -> None:
    # 1. Load settings
    settings = LoadSettings()

    # 2. Read from GCS data.json
    loader = Load(config=settings)
    data = loader.load_from_gcs(gcs_uri)

    # 3. Validate data is correct before loading
    loader.validate_schema(data)
    nb_stations = len(data["stations"])
    logger.info(
        "Read %s: snapshot %s, %d stations",
        gcs_uri,
        data["snapshot_id"],
        nb_stations,
    )

    # 4. Load to BigQuery table
    loader.load_to_bigquery(data)

    logger.info("Loaded snapshot %s to BigQuery", data["snapshot_id"])


@functions_framework.cloud_event
def load(cloud_event: CloudEvent) -> None:
    """Triggered by a Pub/Sub message whose body is the `gs://` URI of data.json.

    Any exception propagates: the message is redelivered (retry / dead-letter).
    """
    pub_sub_message = cloud_event.data["message"]["data"]
    load_snapshot(gcs_uri=base64.b64decode(pub_sub_message).decode())


if __name__ == "__main__":
    # local run: python main_load.py gs://bucket/stations/raw_data/<date>/<time>/data.json
    load_snapshot(sys.argv[1])
