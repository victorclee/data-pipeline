"""Ingest step: discover one (feed, month), download it to raw, record it in the ledger."""

import posixpath
import time

import httpx
from fsspec import AbstractFileSystem

from tlc_weather.ledger import Ledger, Status
from tlc_weather.metrics import StageMetric, StageMetrics
from tlc_weather.tlc_source import TlcSource

STAGE = "ingest"


def raw_path(raw_root: str, feed: str, month: str) -> str:
    return posixpath.join(raw_root, feed, f"month={month}", f"{feed}_{month}.parquet")


def ingest_month(
    source: TlcSource,
    ledger: Ledger,
    metrics: StageMetrics,
    fs: AbstractFileSystem,
    raw_root: str,
    month: str,
    run_id: str,
) -> Status | None:
    """Bring one month to `downloaded` if new or changed upstream.

    Returns None if not published, LOADED if skipped (already loaded, same etag),
    DOWNLOADED on success, FAILED if the download broke (error kept in the ledger).
    Always writes one ops.stage_metrics row.
    """
    started = time.monotonic()
    outcome, label, size = _ingest(source, ledger, fs, raw_root, month, run_id)
    metrics.record(
        StageMetric(
            run_id=run_id,
            stage=STAGE,
            feed=source.feed,
            month=month,
            status=label,
            size_bytes=size,
            duration_ms=int((time.monotonic() - started) * 1000),
        )
    )
    return outcome


def _ingest(
    source: TlcSource,
    ledger: Ledger,
    fs: AbstractFileSystem,
    raw_root: str,
    month: str,
    run_id: str,
) -> tuple[Status | None, str, int | None]:
    feed = source.feed
    meta = source.remote_meta(month)
    if meta is None:
        return None, "unpublished", None
    if not ledger.needs_work(feed, month, meta):
        return Status.LOADED, "skipped", None

    ledger.register(feed, month, meta, run_id)
    dest = raw_path(raw_root, feed, month)
    try:
        sha256 = source.fetch(month, dest, fs)
    except (httpx.HTTPError, OSError) as exc:
        ledger.fail(feed, month, run_id, f"{type(exc).__name__}: {exc}")
        return Status.FAILED, Status.FAILED.value, None
    ledger.advance(feed, month, Status.DOWNLOADED, run_id, sha256=sha256)
    return Status.DOWNLOADED, Status.DOWNLOADED.value, int(fs.size(dest))
