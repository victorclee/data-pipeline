import hashlib
from datetime import date
from pathlib import Path

import httpx
import pytest
import respx
from fsspec.implementations.local import LocalFileSystem

from tlc_weather.ledger import RemoteMeta
from tlc_weather.sources import SizeMismatch
from tlc_weather.tlc_source import TlcSource

BASE = "https://cdn.example/trip-data"


@pytest.fixture
def source() -> TlcSource:
    return TlcSource("yellow", httpx.Client(), base_url=BASE)


def test_url_built_from_feed_and_month(source: TlcSource) -> None:
    assert source.url("2024-01") == f"{BASE}/yellow_tripdata_2024-01.parquet"


@respx.mock
def test_remote_meta_reads_etag_and_size(source: TlcSource) -> None:
    url = source.url("2024-01")
    respx.head(url).respond(200, headers={"ETag": '"abc"', "Content-Length": "1234"})

    assert source.remote_meta("2024-01") == RemoteMeta(url, '"abc"', 1234)


@pytest.mark.parametrize("status", [403, 404])
@respx.mock
def test_unpublished_month_returns_none(source: TlcSource, status: int) -> None:
    respx.head(source.url("2099-01")).respond(status)

    assert source.remote_meta("2099-01") is None


@pytest.mark.parametrize(
    ("today", "unpublished"),
    [
        (date(2024, 4, 30), True),  # Jan within the publish window (TLC lags ~2 months)
        (date(2024, 5, 1), False),  # Jan should be out by now: 403 is a block, not a lag
    ],
)
@pytest.mark.parametrize("status", [403, 404])
@respx.mock
def test_missing_old_month_is_an_error_not_unpublished(
    status: int, today: date, unpublished: bool
) -> None:
    """The CDN answers 403 when it throttles too; an old month must fail, not be skipped."""
    source = TlcSource("yellow", httpx.Client(), base_url=BASE, today=lambda: today)
    respx.head(source.url("2024-01")).respond(status)

    if unpublished:
        assert source.remote_meta("2024-01") is None
    else:
        with pytest.raises(httpx.HTTPStatusError):
            source.remote_meta("2024-01")


@respx.mock
def test_html_403_is_a_block_even_inside_the_window() -> None:
    """Unpublished = 403 application/xml (S3); a CloudFront block = 403 text/html."""
    source = TlcSource("yellow", httpx.Client(), base_url=BASE, today=lambda: date(2024, 2, 15))
    respx.head(source.url("2024-01")).respond(403, headers={"Content-Type": "text/html"})

    with pytest.raises(httpx.HTTPStatusError):
        source.remote_meta("2024-01")


@respx.mock
def test_server_error_raises(source: TlcSource) -> None:
    respx.head(source.url("2024-01")).respond(500)

    with pytest.raises(httpx.HTTPStatusError):
        source.remote_meta("2024-01")


@respx.mock
def test_fetch_writes_file_and_returns_sha256(source: TlcSource, tmp_path: Path) -> None:
    body = b"PAR1 fake parquet bytes"
    respx.get(source.url("2024-01")).respond(200, content=body)
    dest = str(tmp_path / "raw" / "yellow_2024-01.parquet")

    digest = source.fetch("2024-01", dest, LocalFileSystem())

    assert Path(dest).read_bytes() == body
    assert digest == hashlib.sha256(body).hexdigest()
    assert list(Path(dest).parent.iterdir()) == [Path(dest)]  # no temp left


@respx.mock
def test_fetch_failure_leaves_no_file(source: TlcSource, tmp_path: Path) -> None:
    respx.get(source.url("2024-01")).mock(side_effect=httpx.ReadError("connection dropped"))
    dest = tmp_path / "yellow_2024-01.parquet"

    with pytest.raises(httpx.ReadError):
        source.fetch("2024-01", str(dest), LocalFileSystem())

    assert list(tmp_path.iterdir()) == []


@respx.mock
def test_fetch_http_error_keeps_existing_file(source: TlcSource, tmp_path: Path) -> None:
    dest = tmp_path / "yellow_2024-01.parquet"
    dest.write_bytes(b"old good copy")
    respx.get(source.url("2024-01")).respond(500)

    with pytest.raises(httpx.HTTPStatusError):
        source.fetch("2024-01", str(dest), LocalFileSystem())

    assert dest.read_bytes() == b"old good copy"
    assert list(tmp_path.iterdir()) == [dest]


@respx.mock
def test_fetch_size_mismatch_keeps_existing_file(source: TlcSource, tmp_path: Path) -> None:
    dest = tmp_path / "yellow_2024-01.parquet"
    dest.write_bytes(b"old good copy")
    respx.get(source.url("2024-01")).respond(200, content=b"BAD")

    with pytest.raises(SizeMismatch, match="expected 999 bytes, got 3"):
        source.fetch("2024-01", str(dest), LocalFileSystem(), expected_size=999)

    assert dest.read_bytes() == b"old good copy"
    assert list(tmp_path.iterdir()) == [dest]
