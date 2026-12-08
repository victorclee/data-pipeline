import hashlib
from datetime import date
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import duckdb
import httpx
import pytest
import respx
from fsspec.implementations.local import LocalFileSystem

from tlc_weather import db
from tlc_weather.ingest import ingest_month
from tlc_weather.ledger import Ledger, Status
from tlc_weather.metrics import StageMetrics
from tlc_weather.weather_source import HOURLY_VARS, OpenMeteoSource

BASE = "https://archive.example/v1/archive"


def source(today: date = date(2024, 3, 1)) -> OpenMeteoSource:
    return OpenMeteoSource(httpx.Client(), today=lambda: today, base_url=BASE)


def _query(url: str) -> dict[str, list[str]]:
    return parse_qs(urlsplit(url).query)


def test_url_requests_month_hourly_vars_in_utc() -> None:
    q = _query(source().url("2024-01"))

    assert q["start_date"] == ["2024-01-01"]
    assert q["end_date"] == ["2024-01-31"]
    assert q["hourly"] == [",".join(HOURLY_VARS)]
    assert q["timezone"] == ["GMT"]
    assert (q["latitude"], q["longitude"]) == (["40.78"], ["-73.97"])


def test_url_handles_leap_february() -> None:
    assert _query(source().url("2024-02"))["end_date"] == ["2024-02-29"]


@pytest.mark.parametrize(
    ("today", "published"),
    [
        (date(2024, 2, 5), False),  # month end + 5 day archive lag not passed yet
        (date(2024, 2, 6), True),
    ],
)
def test_month_published_after_archive_lag(today: date, published: bool) -> None:
    meta = source(today).remote_meta("2024-01")

    assert (meta is not None) is published
    if meta is not None:
        assert meta.url == source(today).url("2024-01")
        assert meta.etag is None


def test_filename_is_fixed_json() -> None:
    assert source().filename("2024-01") == "open_meteo.json"


@respx.mock
def test_fetch_saves_raw_json(tmp_path: Path) -> None:
    body = b'{"hourly": {}}'
    src = source()
    respx.get(src.url("2024-01")).respond(200, content=body)
    dest = tmp_path / "w.json"

    digest = src.fetch("2024-01", str(dest), LocalFileSystem())

    assert dest.read_bytes() == body
    assert digest == hashlib.sha256(body).hexdigest()


@respx.mock
def test_fetch_api_error_raises(tmp_path: Path) -> None:
    src = source()
    respx.get(src.url("2024-01")).respond(400, json={"error": True, "reason": "bad date"})

    with pytest.raises(httpx.HTTPStatusError):
        src.fetch("2024-01", str(tmp_path / "w.json"), LocalFileSystem())


@respx.mock
def test_ingest_month_works_with_weather_source(tmp_path: Path) -> None:
    conn: duckdb.DuckDBPyConnection = db.connect(":memory:")
    ledger, metrics, src = Ledger(conn), StageMetrics(conn), source()
    respx.get(src.url("2024-01")).respond(200, content=b"{}")

    status = ingest_month(src, ledger, metrics, LocalFileSystem(), str(tmp_path), "2024-01", "r1")

    assert status is Status.DOWNLOADED
    assert (tmp_path / "weather" / "month=2024-01" / "open_meteo.json").exists()
    entry = ledger.get("weather", "2024-01")
    assert entry is not None
    assert (entry.status, entry.etag) == (Status.DOWNLOADED, None)
