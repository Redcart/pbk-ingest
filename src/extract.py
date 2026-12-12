import asyncio
import json
import logging
import time
from datetime import datetime

import httpx
from google.cloud import storage

from src.parsing import station_status_from_response
from src.settings import ExtractSettings

logger = logging.getLogger(__name__)

SOURCE = "publibike"
# the master is a single point of failure (no master, no snapshot): retry it longer
MASTER_ATTEMPTS = 5
MASTER_BACKOFF_SECONDS = 2

PAGE_ATTEMPTS = 3
PAGE_BACKOFF_SECONDS = 0.5


# Raise custom error when the API renders not usable output
class MasterDataError(ValueError):
    """The master endpoint answered, but without a usable station list."""


# Check if the error can lead to a retry (transport, servers errors should be retried)
def is_retryable(error: Exception) -> bool:
    """Transport errors, 5xx and an unusable master answer are transient so retryable; 4xx is not."""
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.status_code >= 500
    return isinstance(error, httpx.TransportError | MasterDataError)


# Launch a python method with number of retries and backoff duration
async def with_retries(call, label: str, attempts: int, backoff_seconds: float):
    """Await `call()`, retrying transient errors with a linear backoff.

    Args:
        call: zero-argument function returning a new awaitable on each call (a
            coroutine can only be awaited once), e.g. `lambda: self.fetch(client)`.
        label: name used in the warning logs only, e.g. "master".
        attempts: maximum number of tries, the first one included.
        backoff_seconds: base wait; after attempt n it sleeps backoff_seconds * n.

    Returns:
        Whatever `call()` returns on the first successful attempt.

    Raises:
        The last error, as soon as it is not retryable (see `is_retryable`) or
        when `attempts` is reached.

    Example:
        attempts=3, backoff_seconds=0.5 -> try, wait 0.5 s, try, wait 1 s, try.
    """
    for attempt in range(1, attempts + 1):
        try:
            return await call()
        except Exception as exc:
            if attempt == attempts or not is_retryable(exc):
                raise
            logger.warning(
                "%s failed (%r), attempt %d/%d", label, exc, attempt, attempts
            )
            await asyncio.sleep(backoff_seconds * attempt)


class Extract:
    """Collect one PubliBike snapshot and store it in GCS.

    Flow: master (all stations) -> one page per station -> merge into a snapshot
    -> write `raw.jsonl` and `data.json`. Every API call comes as a pair:
    `fetch_*` makes one attempt, `get_*` wraps it in `with_retries`.
    """

    def __init__(
        self,
        config: ExtractSettings,
        gcs_client: storage.Client | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self.config = config
        self.gcs_client = gcs_client or storage.Client(project=config.gcp_project_id)
        self.transport = transport or httpx.AsyncHTTPTransport(retries=2)

    async def _fetch_master_data(self, client: httpx.AsyncClient) -> list[dict]:
        """One attempt: GET the master and return `velospot.responseData`.

        Args:
            client: shared `httpx.AsyncClient` (timeout and transport already set).

        Returns:
            The station list, one dict per station (~1,700), e.g.
            {"station_id": "SElv...", "station_name": "1820 Restaurant - Montreux",
             "stationNumber": "600654", "lat": "46.4349", "lng": "6.9098",
             "detailsRoute": "https://www.velospot.info/customer/public/getStationInfo/...",
             "totalBike": 3, ...}

        Raises:
            httpx.HTTPStatusError: 3xx, 4xx or 5xx answer.
            MasterDataError: HTTP 200 but the body is not JSON, or `velospot` is
                null / `responseData` is missing or empty.
        """
        response = await client.get(self.config.api_master_url)
        # raise errors on 3xx, 4xx and 5xx http errors
        response.raise_for_status()
        try:
            # sometimes the API output 200 but the json is empty
            payload = response.json()
        except ValueError as exc:
            raise MasterDataError(
                f"master data is not JSON: {response.text[:200]!r}"
            ) from exc
        velospot = payload.get("velospot") if isinstance(payload, dict) else None
        stations = velospot.get("responseData") if isinstance(velospot, dict) else None
        if not stations:
            # Sometimes the api answers 200 and output a non empty object but it is not dict
            raise MasterDataError(
                f"master returned no stations: {response.text[:200]!r}"
            )
        return stations

    async def get_master_data(self, client: httpx.AsyncClient) -> list[dict]:
        """Fetch the master with retries (MASTER_ATTEMPTS, the single point of failure).

        Same input and output as `_fetch_master_data`. Transport errors, 5xx and
        `MasterDataError` are retried; a 4xx fails immediately. After the last
        attempt the error propagates and the run fails.
        """
        return await with_retries(
            call=lambda: self._fetch_master_data(client),
            label="master",
            attempts=MASTER_ATTEMPTS,
            backoff_seconds=MASTER_BACKOFF_SECONDS,
        )

    async def _fetch_station_data(
        self, client: httpx.AsyncClient, semaphore: asyncio.Semaphore, url: str
    ) -> str:
        """One attempt: GET one station page and return its raw body.

        Args:
            client: shared `httpx.AsyncClient`.
            semaphore: caps the number of requests in flight (MAX_CONCURRENT_REQUESTS).
            url: the station's own `detailsRoute` from the master, never built.

        Returns:
            The body as text: JSON wrapping an HTML fragment, e.g.
            '{"renderHtml": "<div>...<table>...</table></div>"}'.

        Raises:
            httpx.HTTPStatusError: 3xx, 4xx or 5xx answer.
        """
        async with semaphore:
            response = await client.get(url)
        response.raise_for_status()
        return response.text

    async def get_station_data(
        self, client: httpx.AsyncClient, semaphore: asyncio.Semaphore, master: dict
    ) -> tuple[dict, str]:
        """Fetch one station page with retries, parse it, merge it with the master.

        One flaky page must not kill the run, hence the retries (PAGE_ATTEMPTS).
        Only the fetch is retried: a parser error fails immediately.

        Args:
            client: shared `httpx.AsyncClient`.
            semaphore: caps the number of requests in flight.
            master: one item of the master list (needs `detailsRoute`, `station_id`,
                `station_name`, `station_address`, `lat`, `lng`, `stationNumber`).

        Returns:
            (station, raw body): the merged station and the untouched response, e.g.
            ({"station_id": "SElv...", "lat": 46.4349, "lng": 6.9098,
              "details_route": "https://...",
              "status": {"bikes": [{"bike_id": "23485", "range": "41-50 km"}],
                         "total_bikes": 1, "total_electrical_bikes": 1,
                         "total_non_electrical_bikes": 0}},
             '{"renderHtml": "<div>..."}')

        Raises:
            httpx.HTTPStatusError / httpx.TransportError: after the last attempt.
            Parsing errors from `station_status_from_response` (layout changed).
        """
        url = master["detailsRoute"]
        body = await with_retries(
            call=lambda: self._fetch_station_data(client, semaphore, url),
            label=f"GET {url}",
            attempts=PAGE_ATTEMPTS,
            backoff_seconds=PAGE_BACKOFF_SECONDS,
        )
        # Unwrap the html response
        # Parse the html in a list of [Bike(bike_id="23485", range="41-50 km"), ...]
        status = station_status_from_response(body)

        expected_nb_bikes = master.get("totalBike")
        nb_of_bikes = status.total_bikes
        if expected_nb_bikes is not None and expected_nb_bikes != nb_of_bikes:
            logger.debug(
                "station %s: master says %s bikes, page has %s",
                master["station_id"],
                expected_nb_bikes,
                nb_of_bikes,
            )
        station = {
            "station_id": master["station_id"],
            "station_name": master["station_name"],
            "station_address": master["station_address"],
            "lat": float(master["lat"]),
            "lng": float(master["lng"]),
            "station_number": master["stationNumber"],
            "details_route": master["detailsRoute"],
            "status": status.model_dump(),
        }
        # return the parsed and clean version alongside raw for a station
        # station goes to data.json and body to raw.jsonl
        return station, body

    async def get_all_stations_data(self, now: datetime) -> tuple[dict, dict[str, str]]:
        """Master, then every station concurrently, merged into one snapshot.

        Any station that still fails after its retries fails the whole run, so a
        half-built snapshot is never written or published.

        Args:
            now: the run start truncated to the minute (UTC), e.g. 2026-12-07 10:35:00.

        Returns:
            (snapshot, raw_pages):
            - snapshot: {"snapshot_id": "20261207T103500Z",
                         "observed_at": "2026-12-07T10:35:00Z",
                         "source": "publibike", "stations": [...]}
            - raw_pages: {station_id: raw response body}, for `raw.jsonl`.
        """
        semaphore = asyncio.Semaphore(self.config.max_concurrent_requests)
        timeout = httpx.Timeout(self.config.request_timeout_seconds)
        async with httpx.AsyncClient(
            timeout=timeout, transport=self.transport
        ) as client:
            started = time.perf_counter()
            masters = await self.get_master_data(client)
            nb_stations = len(masters)
            logger.info("Master: %d stations, fetching station pages", nb_stations)
            results = await asyncio.gather(
                *(self.get_station_data(client, semaphore, m) for m in masters)
            )

        logger.info(
            "Fetched and parsed %d stations in %.1fs",
            len(results),
            time.perf_counter() - started,
        )
        snapshot = {
            "snapshot_id": now.strftime("%Y%m%dT%H%M%SZ"),
            "observed_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "source": SOURCE,
            "stations": [station for station, _ in results],
        }
        raw_pages = {station["station_id"]: body for station, body in results}
        # data.json , raw.jsonl
        return snapshot, raw_pages

    def write_to_gcs(self, data: dict, raw_pages: dict[str, str], now: datetime) -> str:
        """Write raw.jsonl, then data.json. Return the `gs://` URI of data.json.

        Args:
            data: the snapshot from `get_all_stations_data`.
            raw_pages: {station_id: raw body}, written one JSON line per station.
            now: run start, used to build the date and time folders.

        Returns:
            e.g. "gs://<bucket>/stations/raw_data/2026-12-07/10:35:00/data.json";
            `raw.jsonl` sits next to it. The URI is what goes into Pub/Sub.
        """
        # 1. Get GCS paths
        prefix = self.config.gcs_output_prefix_template.format(
            date=now.strftime("%Y-%m-%d"), time=now.strftime("%H:%M:%S")
        )
        data_path = f"{prefix}/data.json"
        raw_path = f"{prefix}/raw.jsonl"
        bucket = self.gcs_client.bucket(self.config.gcs_bucket)

        # 2. a) Write raw.jsonl first
        # one line per station, response body untouched; GCS bills per object, not per byte
        raw = "\n".join(
            json.dumps({"station_id": station_id, "body": body}, ensure_ascii=False)
            for station_id, body in raw_pages.items()
        )
        # raw first, data.json last: a data.json never exists without its raw data
        bucket.blob(raw_path).upload_from_string(
            raw, content_type="application/x-ndjson"
        )
        logger.info(
            "Wrote gs://%s/%s (%d KB)",
            self.config.gcs_bucket,
            raw_path,
            len(raw) // 1024,
        )
        # 2. b) Write data.json parsed and clean data ready to be loaded
        payload = json.dumps(data, ensure_ascii=False)
        bucket.blob(data_path).upload_from_string(
            payload, content_type="application/json"
        )
        logger.info(
            "Wrote gs://%s/%s (%d KB)",
            self.config.gcs_bucket,
            data_path,
            len(payload) // 1024,
        )
        # 3. Return path of data.json in Pub/Sub Topic for Load step
        return f"gs://{self.config.gcs_bucket}/{data_path}"
