"""NYC TLC trip-record source: discover and download monthly parquet files."""

import httpx
from fsspec import AbstractFileSystem

from tlc_weather.ledger import RemoteMeta
from tlc_weather.sources import atomic_download

TLC_CDN = "https://d37ci6vzurychx.cloudfront.net/trip-data"
_NOT_PUBLISHED = frozenset({403, 404})


def tlc_filename(feed: str, month: str) -> str:
    return f"{feed}_{month}.parquet"


class TlcSource:
    def __init__(self, feed: str, http: httpx.Client, base_url: str = TLC_CDN) -> None:
        self.feed = feed
        self._http = http
        self._base = base_url.rstrip("/")

    def url(self, month: str) -> str:
        return f"{self._base}/{self.feed}_tripdata_{month}.parquet"

    def filename(self, month: str) -> str:
        return tlc_filename(self.feed, month)

    def remote_meta(self, month: str) -> RemoteMeta | None:
        """HEAD the month's file. None if not published (CDN answers 403/404)."""
        url = self.url(month)
        resp = self._http.head(url)
        if resp.status_code in _NOT_PUBLISHED:
            return None
        resp.raise_for_status()
        length = resp.headers.get("Content-Length")
        return RemoteMeta(url, resp.headers.get("ETag"), int(length) if length else None)

    def fetch(
        self, month: str, dest: str, fs: AbstractFileSystem, expected_size: int | None = None
    ) -> str:
        return atomic_download(self._http, self.url(month), dest, fs, expected_size)
