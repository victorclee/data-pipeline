import hashlib
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import httpx
import pytest
import respx
from conftest import Warehouse
from fsspec.implementations.local import LocalFileSystem

from tlc_weather.ingest import ingest_month
from tlc_weather.ledger import Status
from tlc_weather.tlc_source import TlcSource

BASE = "https://cdn.example/trip-data"
MONTH = "2024-01"
BODY = b"PAR1 fake parquet bytes"


@dataclass
class Env(Warehouse):
    source: TlcSource
    http: respx.MockRouter

    def run(self, run_id: str = "r1", month: str = MONTH) -> Status | None:
        return ingest_month(
            self.source,
            self.ledger,
            self.metrics,
            LocalFileSystem(),
            str(self.raw_root),
            month,
            run_id,
        )

    @property
    def dest(self) -> Path:
        return self.raw_root / "yellow" / f"month={MONTH}" / f"yellow_{MONTH}.parquet"


@pytest.fixture
def env(wh: Warehouse) -> Iterator[Env]:
    with respx.mock(assert_all_called=False) as router:
        # mid-Feb: Jan is still inside TLC's publish window, so 403/404 = not published yet
        today = date(2024, 2, 15)
        source = TlcSource("yellow", httpx.Client(), base_url=BASE, today=lambda: today)
        yield Env(wh.conn, wh.ledger, wh.metrics, wh.raw_root, source, router)


def _publish(env: Env, etag: str = '"v1"', body: bytes = BODY) -> respx.Route:
    url = env.source.url(MONTH)
    env.http.head(url).respond(200, headers={"ETag": etag, "Content-Length": str(len(body))})
    return env.http.get(url).respond(200, content=body)


def test_unpublished_month_does_nothing(env: Env) -> None:
    env.http.head(env.source.url(MONTH)).respond(403)

    assert env.run() is None
    assert env.ledger.get("yellow", MONTH) is None
    assert not env.raw_root.exists()


def test_new_month_is_downloaded_and_recorded(env: Env) -> None:
    _publish(env)

    assert env.run() is Status.DOWNLOADED

    assert env.dest.read_bytes() == BODY
    entry = env.entry("yellow", MONTH)
    assert entry.status is Status.DOWNLOADED
    assert entry.etag == '"v1"'
    assert entry.sha256 == hashlib.sha256(BODY).hexdigest()
    assert entry.run_id == "r1"


def _mark_loaded(env: Env, run_id: str = "r1") -> None:
    env.ledger.advance("yellow", MONTH, Status.VALIDATED, run_id)
    env.ledger.advance("yellow", MONTH, Status.LOADED, run_id)


def test_loaded_month_with_same_etag_is_skipped(env: Env) -> None:
    get = _publish(env)
    env.run("r1")
    _mark_loaded(env)

    assert env.run("r2") is Status.LOADED

    assert get.call_count == 1
    entry = env.entry("yellow", MONTH)
    assert (entry.status, entry.run_id) == (Status.LOADED, "r1")


def test_changed_etag_downloads_again(env: Env) -> None:
    _publish(env, etag='"v1"', body=b"old")
    env.run("r1")
    _mark_loaded(env)
    _publish(env, etag='"v2"', body=b"new")

    assert env.run("r2") is Status.DOWNLOADED

    assert env.dest.read_bytes() == b"new"
    entry = env.entry("yellow", MONTH)
    assert (entry.status, entry.etag, entry.run_id) == (Status.DOWNLOADED, '"v2"', "r2")


def test_download_failure_is_recorded_not_raised(env: Env) -> None:
    _publish(env).mock(side_effect=httpx.ReadError("connection dropped"))

    assert env.run() is Status.FAILED

    entry = env.entry("yellow", MONTH)
    assert entry.status is Status.FAILED
    assert entry.error is not None and "connection dropped" in entry.error
    assert entry.attempts == 1
    assert not env.dest.exists()


def test_failed_month_is_retried_next_run(env: Env) -> None:
    _publish(env).mock(side_effect=httpx.ReadError("connection dropped"))
    env.run("r1")
    _publish(env)

    assert env.run("r2") is Status.DOWNLOADED
    entry = env.entry("yellow", MONTH)
    assert (entry.status, entry.attempts, entry.error) == (Status.DOWNLOADED, 1, None)


@pytest.mark.parametrize(
    ("setup", "status", "size_bytes"),
    [
        ("unpublished", "unpublished", None),
        ("new", "downloaded", len(BODY)),
        ("broken", "failed", None),
    ],
)
def test_each_call_writes_one_stage_metric(
    env: Env, setup: str, status: str, size_bytes: int | None
) -> None:
    if setup == "unpublished":
        env.http.head(env.source.url(MONTH)).respond(404)
    elif setup == "new":
        _publish(env)
    else:
        _publish(env).mock(side_effect=httpx.ReadError("boom"))

    env.run("r1")

    [m] = env.metrics_for("r1")
    assert (m.stage, m.feed, m.month, m.status) == ("ingest", "yellow", MONTH, status)
    assert m.size_bytes == size_bytes
    assert m.duration_ms >= 0


def test_skipped_month_writes_skipped_metric(env: Env) -> None:
    _publish(env)
    env.run("r1")
    _mark_loaded(env)

    env.run("r2")

    [m] = env.metrics_for("r2")
    assert m.status == "skipped"


def test_size_differs_from_head_fails(env: Env) -> None:
    """HEAD and GET saw different files (changed upstream mid-run): etag can't be trusted."""
    url = env.source.url(MONTH)
    env.http.head(url).respond(200, headers={"ETag": '"v1"', "Content-Length": "999"})
    env.http.get(url).respond(200, content=BODY)

    assert env.run() is Status.FAILED

    entry = env.entry("yellow", MONTH)
    assert entry.error == f"size mismatch vs HEAD: expected 999 bytes, got {len(BODY)}"
    assert not env.dest.exists()
    [m] = env.metrics_for("r1")
    assert m.size_bytes == len(BODY)  # what actually arrived


def test_size_mismatch_keeps_previous_good_file(env: Env) -> None:
    _publish(env, etag='"v1"', body=b"old")
    env.run("r1")
    _mark_loaded(env)
    url = env.source.url(MONTH)
    env.http.head(url).respond(200, headers={"ETag": '"v2"', "Content-Length": "999"})
    env.http.get(url).respond(200, content=b"new")

    assert env.run("r2") is Status.FAILED

    assert env.dest.read_bytes() == b"old"


def test_error_after_register_is_recorded(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    """An IO error after the ledger row exists must not leave it pending with no trace."""
    _publish(env)

    def vanished(*args: object, **kwargs: object) -> str:
        return "sha-of-a-file-that-is-gone"  # e.g. raw dir cleaned between write and stat

    monkeypatch.setattr(env.source, "fetch", vanished)

    assert env.run() is Status.FAILED
    entry = env.entry("yellow", MONTH)
    assert (entry.status, entry.attempts) == (Status.FAILED, 1)
    assert entry.error is not None and entry.error.startswith("FileNotFoundError")
