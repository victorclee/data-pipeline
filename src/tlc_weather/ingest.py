"""Ingest step: discover one (feed, month), download it to raw, record it in the ledger."""

from functools import partial

import httpx
from fsspec import AbstractFileSystem

from tlc_weather.ledger import Ledger, Status
from tlc_weather.metrics import StageMetrics, StageOutcome, run_stage
from tlc_weather.sources import Source, raw_path

STAGE = "ingest"


def ingest_month(
    source: Source,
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
    body = partial(_ingest, source, ledger, fs, raw_root, month, run_id)
    return run_stage(metrics, run_id=run_id, stage=STAGE, feed=source.feed, month=month, body=body)


def _ingest(
    source: Source,
    ledger: Ledger,
    fs: AbstractFileSystem,
    raw_root: str,
    month: str,
    run_id: str,
) -> StageOutcome:
    feed = source.feed
    meta = source.remote_meta(month)
    if meta is None:
        return StageOutcome(None, "unpublished")
    if not ledger.needs_work(feed, month, meta):
        return StageOutcome(Status.LOADED, "skipped")

    ledger.register(feed, month, meta, run_id)
    dest = raw_path(raw_root, feed, month, source.filename(month))
    try:
        sha256 = source.fetch(month, dest, fs)
    except (httpx.HTTPError, OSError) as exc:
        ledger.fail(feed, month, run_id, f"{type(exc).__name__}: {exc}")
        return StageOutcome(Status.FAILED, "failed")
    size = int(fs.size(dest))
    if meta.content_length is not None and size != meta.content_length:
        msg = f"size mismatch: HEAD said {meta.content_length} bytes, got {size}"
        ledger.fail(feed, month, run_id, msg)
        return StageOutcome(Status.FAILED, "failed", size_bytes=size)
    ledger.advance(feed, month, Status.DOWNLOADED, run_id, sha256=sha256)
    return StageOutcome(Status.DOWNLOADED, "downloaded", size_bytes=size)
