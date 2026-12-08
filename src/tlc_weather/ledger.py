"""File ledger: one row per source unit (feed, month), tracking load status."""

from dataclasses import dataclass
from enum import StrEnum

import duckdb


class Status(StrEnum):
    PENDING = "pending"
    DOWNLOADED = "downloaded"
    VALIDATED = "validated"
    LOADED = "loaded"
    FAILED = "failed"


_NEXT: dict[Status, Status] = {
    Status.PENDING: Status.DOWNLOADED,
    Status.DOWNLOADED: Status.VALIDATED,
    Status.VALIDATED: Status.LOADED,
}


class IllegalTransition(Exception):
    pass


@dataclass(frozen=True)
class RemoteMeta:
    url: str
    etag: str | None
    content_length: int | None


@dataclass(frozen=True)
class LedgerEntry:
    feed: str
    month: str
    status: Status
    source_url: str
    etag: str | None
    run_id: str
    sha256: str | None
    row_count: int | None
    error: str | None
    note: str | None
    attempts: int


_COLUMNS = "feed, month, status, source_url, etag, run_id, sha256, row_count, error, note, attempts"

_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.ledger (
    feed VARCHAR NOT NULL,
    month VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    source_url VARCHAR NOT NULL,
    etag VARCHAR,
    run_id VARCHAR NOT NULL,
    sha256 VARCHAR,
    row_count BIGINT,
    error VARCHAR,
    note VARCHAR,
    attempts INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (feed, month)
);
"""


class Ledger:
    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self._conn.execute(_SCHEMA)

    def needs_work(self, feed: str, month: str, remote: RemoteMeta) -> bool:
        entry = self.get(feed, month)
        if entry is None or entry.status is not Status.LOADED:
            return True
        return entry.etag != remote.etag

    def register(self, feed: str, month: str, remote: RemoteMeta, run_id: str) -> None:
        """Start (or restart) a unit at pending. Keeps attempts; clears per-try results + note."""
        self._conn.execute(
            f"INSERT INTO ops.ledger ({_COLUMNS}) "
            "VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, 0) "
            "ON CONFLICT (feed, month) DO UPDATE SET status = excluded.status, "
            "source_url = excluded.source_url, etag = excluded.etag, "
            "run_id = excluded.run_id, sha256 = NULL, row_count = NULL, error = NULL, note = NULL",
            [feed, month, Status.PENDING.value, remote.url, remote.etag, run_id],
        )

    def advance(
        self,
        feed: str,
        month: str,
        to: Status,
        run_id: str,
        sha256: str | None = None,
        row_count: int | None = None,
        note: str | None = None,
    ) -> None:
        """Move a unit one step forward. Raises IllegalTransition on any other move."""
        current = self.get(feed, month)
        if current is None or _NEXT.get(current.status) is not to:
            frm = current.status.value if current else "none"
            raise IllegalTransition(f"{feed} {month}: {frm} -> {to.value}")
        self._conn.execute(
            "UPDATE ops.ledger SET status = ?, run_id = ?, "
            "sha256 = coalesce(?, sha256), row_count = coalesce(?, row_count), "
            "note = coalesce(?, note) "
            "WHERE feed = ? AND month = ?",
            [to.value, run_id, sha256, row_count, note, feed, month],
        )

    def fail(self, feed: str, month: str, run_id: str, error: str) -> None:
        """Mark a unit failed from any status, keeping the error and counting the attempt."""
        if self.get(feed, month) is None:
            raise KeyError(f"{feed} {month} not registered")
        self._conn.execute(
            "UPDATE ops.ledger SET status = ?, run_id = ?, error = ?, attempts = attempts + 1 "
            "WHERE feed = ? AND month = ?",
            [Status.FAILED.value, run_id, error, feed, month],
        )

    def get(self, feed: str, month: str) -> LedgerEntry | None:
        row = self._conn.execute(
            f"SELECT {_COLUMNS} FROM ops.ledger WHERE feed = ? AND month = ?",
            [feed, month],
        ).fetchone()
        if row is None:
            return None
        return LedgerEntry(row[0], row[1], Status(row[2]), *row[3:])
