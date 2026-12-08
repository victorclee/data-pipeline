"""Shared test warehouse: real DuckDB in memory, migrated, plus ledger/metrics helpers."""

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pytest

from tlc_weather import db
from tlc_weather.ledger import Ledger, LedgerEntry, RemoteMeta, Status
from tlc_weather.metrics import StageMetrics

_PATH_TO = (Status.DOWNLOADED, Status.VALIDATED, Status.LOADED)


@dataclass
class Warehouse:
    conn: duckdb.DuckDBPyConnection
    ledger: Ledger
    metrics: StageMetrics
    raw_root: Path

    def entry(self, feed: str, month: str) -> LedgerEntry:
        entry = self.ledger.get(feed, month)
        assert entry is not None, f"no ledger entry for {feed} {month}"
        return entry

    def at_status(
        self, feed: str, month: str, status: Status, run_id: str = "r1", etag: str | None = '"v1"'
    ) -> None:
        """(Re)register a month and walk it forward to `status`."""
        self.ledger.register(feed, month, RemoteMeta("https://src.example", etag, None), run_id)
        for step in _PATH_TO[: _PATH_TO.index(status) + 1]:
            self.ledger.advance(feed, month, step, run_id, sha256="x")

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return self.conn.execute(sql).fetchall()


@pytest.fixture
def wh(tmp_path: Path) -> Iterator[Warehouse]:
    conn = db.connect(":memory:")
    yield Warehouse(conn, Ledger(conn), StageMetrics(conn), tmp_path / "raw")
    conn.close()
