"""NYC TLC trip-record source: discover and download monthly parquet files."""

import hashlib
import posixpath

import httpx
from fsspec import AbstractFileSystem

from tlc_weather.ledger import RemoteMeta

TLC_CDN = "https://d37ci6vzurychx.cloudfront.net/trip-data"
_NOT_PUBLISHED = frozenset({403, 404})
_CHUNK = 1 << 20


class TlcSource:
    def __init__(self, feed: str, http: httpx.Client, base_url: str = TLC_CDN) -> None:
        self.feed = feed
        self._http = http
        self._base = base_url.rstrip("/")

    def url(self, month: str) -> str:
        return f"{self._base}/{self.feed}_tripdata_{month}.parquet"

    def remote_meta(self, month: str) -> RemoteMeta | None:
        """HEAD the month's file. None if not published (CDN answers 403/404)."""
        url = self.url(month)
        resp = self._http.head(url)
        if resp.status_code in _NOT_PUBLISHED:
            return None
        resp.raise_for_status()
        length = resp.headers.get("Content-Length")
        return RemoteMeta(url, resp.headers.get("ETag"), int(length) if length else None)

    def fetch(self, month: str, dest: str, fs: AbstractFileSystem) -> str:
        """Stream the month's file to dest atomically (temp + rename). Returns sha256.

        On any failure the temp file is removed and an existing dest is untouched.
        """
        tmp = f"{dest}.tmp"
        digest = hashlib.sha256()
        fs.makedirs(posixpath.dirname(dest), exist_ok=True)
        try:
            with self._http.stream("GET", self.url(month)) as resp:
                resp.raise_for_status()
                with fs.open(tmp, "wb") as out:
                    for chunk in resp.iter_bytes(_CHUNK):
                        digest.update(chunk)
                        out.write(chunk)
            fs.mv(tmp, dest)
        except BaseException:
            if fs.exists(tmp):
                fs.rm(tmp)
            raise
        return digest.hexdigest()
