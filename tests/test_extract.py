import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest

from src.extract import Extract
from src.settings import ExtractSettings

FIXTURES = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 9, 20, 12, 30, tzinfo=UTC)
MASTER_URL = "https://master.test/stations"


def handler(request: httpx.Request) -> httpx.Response:
    if str(request.url) == MASTER_URL:
        return httpx.Response(200, text=(FIXTURES / "master.json").read_text())
    master = json.loads((FIXTURES / "master.json").read_text())["velospot"][
        "responseData"
    ]
    mixed, empty = master
    if str(request.url) == mixed["detailsRoute"]:
        return httpx.Response(200, text=(FIXTURES / "station_mixed.json").read_text())
    if str(request.url) == empty["detailsRoute"]:
        return httpx.Response(200, text=(FIXTURES / "station_empty.json").read_text())
    return httpx.Response(404)


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    monkeypatch.setattr("src.extract.PAGE_BACKOFF_SECONDS", 0)
    monkeypatch.setattr("src.extract.MASTER_BACKOFF_SECONDS", 0)


@pytest.fixture
def settings():
    return ExtractSettings(
        gcp_project_id="p", gcs_bucket="b", pubsub_topic="t", api_master_url=MASTER_URL
    )


def make_extractor(settings, handler=handler, gcs=None):
    return Extract(
        settings, gcs_client=gcs or MagicMock(), transport=httpx.MockTransport(handler)
    )


async def test_get_all_stations_data(settings):
    snapshot, raw = await make_extractor(settings).get_all_stations_data(NOW)

    assert snapshot["snapshot_id"] == "20260920T123000Z"
    assert snapshot["observed_at"] == "2026-09-20T12:30:00Z"
    assert snapshot["source"] == "publibike"
    assert len(snapshot["stations"]) == 2 and len(raw) == 2
    station = snapshot["stations"][0]
    assert isinstance(station["lat"], float)
    assert station["status"]["total_bikes"] == 3
    assert snapshot["stations"][1]["status"]["bikes"] == []


async def test_http_error_fails_the_run(settings):
    def failing(request):
        if str(request.url) == MASTER_URL:
            return handler(request)
        return httpx.Response(500)

    with pytest.raises(httpx.HTTPStatusError):
        await make_extractor(settings, failing).get_all_stations_data(NOW)


async def test_transient_errors_are_retried(settings):
    calls = {}

    def flaky(request):
        url = str(request.url)
        calls[url] = calls.get(url, 0) + 1
        if url != MASTER_URL and calls[url] == 1:
            raise httpx.RemoteProtocolError("Server disconnected", request=request)
        if url != MASTER_URL and calls[url] == 2:
            return httpx.Response(503)
        return handler(request)

    snapshot, _ = await make_extractor(settings, flaky).get_all_stations_data(NOW)

    assert len(snapshot["stations"]) == 2


async def test_persistent_transport_error_fails_the_run(settings):
    def dropping(request):
        if str(request.url) == MASTER_URL:
            return handler(request)
        raise httpx.RemoteProtocolError("Server disconnected", request=request)

    with pytest.raises(httpx.RemoteProtocolError):
        await make_extractor(settings, dropping).get_all_stations_data(NOW)


async def test_client_error_is_not_retried(settings):
    calls = []

    def missing(request):
        calls.append(str(request.url))
        return (
            handler(request) if str(request.url) == MASTER_URL else httpx.Response(404)
        )

    with pytest.raises(httpx.HTTPStatusError):
        await make_extractor(settings, missing).get_all_stations_data(NOW)
    assert len(calls) == 3  # master + one attempt per station


async def test_master_transient_errors_are_retried(settings):
    calls = {"n": 0}

    def flaky_master(request):
        if str(request.url) != MASTER_URL:
            return handler(request)
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(502, text="Proxy Error")
        if calls["n"] == 2:
            return httpx.Response(200, json={"velospot": None})
        return handler(request)

    snapshot, _ = await make_extractor(settings, flaky_master).get_all_stations_data(
        NOW
    )

    assert calls["n"] == 3 and len(snapshot["stations"]) == 2


async def test_master_without_stations_fails_with_the_body(settings):
    calls = {"n": 0}

    def empty_master(request):
        calls["n"] += 1
        return httpx.Response(200, json={"velospot": None})

    with pytest.raises(ValueError, match="no stations.*velospot"):
        await make_extractor(settings, empty_master).get_all_stations_data(NOW)
    assert calls["n"] == 5


async def test_master_not_json_is_retried_then_fails(settings):
    def maintenance_page(request):
        return httpx.Response(200, text="<html>maintenance</html>")

    with pytest.raises(ValueError, match="not JSON.*maintenance"):
        await make_extractor(settings, maintenance_page).get_all_stations_data(NOW)


async def test_parser_failure_fails_the_run(settings):
    def broken(request):
        if str(request.url) == MASTER_URL:
            return handler(request)
        return httpx.Response(
            200, text=json.dumps({"renderHtml": "<div>new layout</div>"})
        )

    with pytest.raises(ValueError, match="bike table"):
        await make_extractor(settings, broken).get_all_stations_data(NOW)


def test_write_to_gcs_writes_raw_then_data_json(settings):
    gcs = MagicMock()
    uploaded = {}

    def blob(name):
        return MagicMock(
            upload_from_string=lambda body, **k: uploaded.__setitem__(name, body)
        )

    gcs.bucket.return_value.blob.side_effect = blob

    uri = make_extractor(settings, gcs=gcs).write_to_gcs(
        {"stations": []}, {"a/b": '{"renderHtml": "x"}', "c": "{}"}, NOW
    )

    prefix = "stations/raw_data/2026-09-20/12:30:00"
    assert uri == f"gs://b/{prefix}/data.json"
    assert list(uploaded) == [f"{prefix}/raw.jsonl", f"{prefix}/data.json"]
    lines = [json.loads(line) for line in uploaded[f"{prefix}/raw.jsonl"].splitlines()]
    assert lines[0] == {"station_id": "a/b", "body": '{"renderHtml": "x"}'}
    assert len(lines) == 2
