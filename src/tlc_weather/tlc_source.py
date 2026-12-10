"""NYC TLC trip-record source: discover and download monthly parquet files."""

from collections.abc import Callable
from datetime import date

import httpx
from fsspec import AbstractFileSystem

from tlc_weather.ledger import RemoteMeta
from tlc_weather.sources import atomic_download

TLC_CDN = "https://d37ci6vzurychx.cloudfront.net/trip-data"
_NOT_PUBLISHED = frozenset({403, 404})
# TLC publishes month M about 2 months after it ends. Until M + PUBLISH_WINDOW_MONTHS starts,
# a 403/404 means "not out yet". After that it means something is wrong: CloudFront also
# answers 403 when it throttles or blocks a client, which must fail the month, not skip it.
# A block also differs in body: an HTML error page, where a missing file is S3's XML. So an
# HTML 403 is a failure even inside the window (the scheduled latest-month run lives there).
PUBLISH_WINDOW_MONTHS = 4


def tlc_filename(feed: str, month: str) -> str:
    return f"{feed}_{month}.parquet"


def _may_be_unpublished(month: str, today: date) -> bool:
    year, mon = (int(p) for p in month.split("-"))
    index = year * 12 + mon - 1 + PUBLISH_WINDOW_MONTHS
    return today < date(index // 12, index % 12 + 1, 1)


class TlcSource:
    def __init__(
        self,
        feed: str,
        http: httpx.Client,
        base_url: str = TLC_CDN,
        today: Callable[[], date] = date.today,
    ) -> None:
        self.feed = feed
        self._http = http
        self._base = base_url.rstrip("/")
        self._today = today

    def url(self, month: str) -> str:
        return f"{self._base}/{self.feed}_tripdata_{month}.parquet"

    def filename(self, month: str) -> str:
        return tlc_filename(self.feed, month)

    def remote_meta(self, month: str) -> RemoteMeta | None:
        """HEAD the month's file. None if not published yet (403/404 inside the window)."""
        url = self.url(month)
        resp = self._http.head(url)
        if (
            resp.status_code in _NOT_PUBLISHED
            and _may_be_unpublished(month, self._today())
            and not resp.headers.get("Content-Type", "").startswith("text/html")
        ):
            return None
        resp.raise_for_status()
        length = resp.headers.get("Content-Length")
        return RemoteMeta(url, resp.headers.get("ETag"), int(length) if length else None)

    def fetch(
        self, month: str, dest: str, fs: AbstractFileSystem, expected_size: int | None = None
    ) -> str:
        return atomic_download(self._http, self.url(month), dest, fs, expected_size)
