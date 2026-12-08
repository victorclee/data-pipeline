"""Source strategy: how a feed finds and fetches one month. Everything else is shared.

Ingest, ledger and metrics work against the `Source` protocol, so a new feed is a new
implementation (TLC parquet, Open-Meteo JSON), not a change to the runner.
"""

import hashlib
import posixpath
from typing import Any, Protocol

import httpx
from fsspec import AbstractFileSystem

from tlc_weather.ledger import RemoteMeta

_CHUNK = 1 << 20


class Source(Protocol):
    feed: str

    def filename(self, month: str) -> str:
        """File name inside raw/<feed>/month=<month>/."""
        ...

    def remote_meta(self, month: str) -> RemoteMeta | None:
        """Upstream identity of the month, or None if not published yet."""
        ...

    def fetch(self, month: str, dest: str, fs: AbstractFileSystem) -> str:
        """Download the month to dest atomically. Returns sha256 of the bytes written."""
        ...


def raw_path(raw_root: str, feed: str, month: str, filename: str) -> str:
    return posixpath.join(raw_root, feed, f"month={month}", filename)


def atomic_download(
    http: httpx.Client,
    url: str,
    dest: str,
    fs: AbstractFileSystem,
    params: dict[str, Any] | None = None,
) -> str:
    """Stream url to dest via dest.tmp + rename. Returns sha256.

    On any failure the temp file is removed and an existing dest is untouched.
    """
    tmp = f"{dest}.tmp"
    digest = hashlib.sha256()
    fs.makedirs(posixpath.dirname(dest), exist_ok=True)
    try:
        with http.stream("GET", url, params=params) as resp:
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
