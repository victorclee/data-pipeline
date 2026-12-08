from collections.abc import Iterator

import pytest

from tlc_weather import db
from tlc_weather.ledger import IllegalTransition, Ledger, RemoteMeta, Status

FEED = "yellow"
MONTH = "2024-01"
REMOTE = RemoteMeta(url="https://example.test/yellow_2024-01.parquet", etag="v1", content_length=10)


@pytest.fixture
def ledger() -> Iterator[Ledger]:
    conn = db.connect(":memory:")
    yield Ledger(conn)
    conn.close()


def test_new_unit_needs_work_and_pending_creates_entry(ledger: Ledger) -> None:
    assert ledger.needs_work(FEED, MONTH, REMOTE)

    ledger.register(FEED, MONTH, REMOTE, run_id="r1")

    entry = ledger.get(FEED, MONTH)
    assert entry is not None
    assert entry.status is Status.PENDING
    assert entry.source_url == REMOTE.url
    assert entry.etag == "v1"
    assert entry.run_id == "r1"


def test_happy_path_reaches_loaded_and_records_fields(ledger: Ledger) -> None:
    ledger.register(FEED, MONTH, REMOTE, run_id="r1")
    ledger.advance(FEED, MONTH, Status.DOWNLOADED, run_id="r1", sha256="abc123")
    ledger.advance(FEED, MONTH, Status.VALIDATED, run_id="r1")
    ledger.advance(FEED, MONTH, Status.LOADED, run_id="r1", row_count=42)

    entry = ledger.get(FEED, MONTH)
    assert entry is not None
    assert entry.status is Status.LOADED
    assert entry.sha256 == "abc123"
    assert entry.row_count == 42


def test_illegal_jump_raises_and_leaves_entry_unchanged(ledger: Ledger) -> None:
    ledger.register(FEED, MONTH, REMOTE, run_id="r1")

    with pytest.raises(IllegalTransition, match="pending -> loaded"):
        ledger.advance(FEED, MONTH, Status.LOADED, run_id="r2", row_count=99)

    entry = ledger.get(FEED, MONTH)
    assert entry is not None
    assert entry.status is Status.PENDING
    assert entry.run_id == "r1"
    assert entry.row_count is None


def test_fail_records_error_and_counts_attempts(ledger: Ledger) -> None:
    ledger.register(FEED, MONTH, REMOTE, run_id="r1")
    ledger.advance(FEED, MONTH, Status.DOWNLOADED, run_id="r1", sha256="abc123")

    ledger.fail(FEED, MONTH, run_id="r1", error="missing column tpep_pickup_datetime")

    entry = ledger.get(FEED, MONTH)
    assert entry is not None
    assert entry.status is Status.FAILED
    assert entry.error == "missing column tpep_pickup_datetime"
    assert entry.attempts == 1


def _bring_to(ledger: Ledger, status: Status) -> None:
    ledger.register(FEED, MONTH, REMOTE, run_id="r1")
    if status is Status.FAILED:
        ledger.fail(FEED, MONTH, run_id="r1", error="boom")
        return
    for step in (Status.DOWNLOADED, Status.VALIDATED, Status.LOADED):
        if status is Status.PENDING:
            return
        ledger.advance(FEED, MONTH, step, run_id="r1")
        if step is status:
            return


@pytest.mark.parametrize(
    ("status", "remote_etag", "expected"),
    [
        (Status.LOADED, "v1", False),  # done, upstream unchanged -> skip
        (Status.LOADED, "v2", True),  # upstream republished -> redo
        (Status.FAILED, "v1", True),  # retry
        (Status.DOWNLOADED, "v1", True),  # stuck mid-pipeline (crashed run) -> redo
    ],
)
def test_needs_work_rerun_rules(
    ledger: Ledger, status: Status, remote_etag: str, expected: bool
) -> None:
    _bring_to(ledger, status)
    remote = RemoteMeta(url=REMOTE.url, etag=remote_etag, content_length=10)

    assert ledger.needs_work(FEED, MONTH, remote) is expected


def test_reregistering_unit_resets_to_pending_without_duplicating(ledger: Ledger) -> None:
    _bring_to(ledger, Status.LOADED)
    ledger.fail(FEED, MONTH, run_id="r1", error="boom")
    republished = RemoteMeta(url=REMOTE.url, etag="v2", content_length=11)

    ledger.register(FEED, MONTH, republished, run_id="r2")

    entry = ledger.get(FEED, MONTH)
    assert entry is not None
    assert entry.status is Status.PENDING
    assert entry.etag == "v2"
    assert entry.run_id == "r2"
    assert entry.sha256 is None
    assert entry.row_count is None
    assert entry.error is None
    assert entry.attempts == 1  # history of failures kept across retries


def test_fail_on_unknown_unit_raises(ledger: Ledger) -> None:
    with pytest.raises(KeyError, match="yellow 2024-01"):
        ledger.fail(FEED, MONTH, run_id="r1", error="boom")


def test_advance_can_attach_note_and_register_clears_it(ledger: Ledger) -> None:
    ledger.register(FEED, MONTH, REMOTE, run_id="r1")
    ledger.advance(FEED, MONTH, Status.DOWNLOADED, run_id="r1", sha256="abc")
    ledger.advance(FEED, MONTH, Status.VALIDATED, run_id="r1", note="schema_drift: x")

    entry = ledger.get(FEED, MONTH)
    assert entry is not None
    assert entry.note == "schema_drift: x"

    ledger.register(FEED, MONTH, REMOTE, run_id="r2")
    entry = ledger.get(FEED, MONTH)
    assert entry is not None
    assert entry.note is None
