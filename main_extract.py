import asyncio
import logging
import sys
from datetime import UTC, datetime

from google.cloud import pubsub_v1

from src.extract import Extract
from src.settings import ExtractSettings

logger = logging.getLogger(__name__)


async def main() -> None:
    logger.info("-" * 50)
    logger.info("STARTING EXTRACTION FROM PBK API TO GOOGLE CLOUD STORAGE BUCKET")
    logger.info("-" * 50)

    # 1. Load settings
    settings = ExtractSettings()
    # Land on the clean x-minutes grid (e.g 12:30:00 and not 12:30:04)
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    logger.info("Extraction %s to gs://%s", now.isoformat(), settings.gcs_bucket)

    # 2. Collect global data and per station data
    extractor = Extract(config=settings)
    data, raw_pages = await extractor.get_all_stations_data(now)
    nb_stations = len(data["stations"])
    nb_bikes = sum(station["status"]["total_bikes"] for station in data["stations"])
    logger.info(
        "Snapshot %s: %d stations, %d bikes",
        data["snapshot_id"],
        nb_stations,
        nb_bikes,
    )

    # 3. Write data.json and raw.jsonl files in GCS bucket
    gcs_uri = extractor.write_to_gcs(data, raw_pages, now)

    # 4. Publish the gs:// URI of data.json to Pub/Sub
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(settings.gcp_project_id, settings.pubsub_topic)
    publisher.publish(topic_path, gcs_uri.encode()).result()
    logger.info("Published %s to Pub/Sub topic %s", gcs_uri, settings.pubsub_topic)

    logger.info("-" * 50)
    logger.info("ENDING EXTRACTION FROM PBK API TO GOOGLE CLOUD STORAGE BUCKET")
    logger.info("-" * 50)


if __name__ == "__main__":
    logging.basicConfig(stream=sys.stdout, level=logging.INFO)
    logging.getLogger("httpx").setLevel(
        logging.WARNING
    )  # one INFO line per station otherwise
    asyncio.run(main())
