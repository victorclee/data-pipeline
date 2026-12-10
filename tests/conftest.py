"""Shared test warehouse: real DuckDB in memory, migrated, plus ledger/metrics helpers."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest

from tlc_weather import db
from tlc_weather.ledger import Ledger, LedgerEntry, RemoteMeta, Status
from tlc_weather.metrics import StageMetric, StageMetrics
from tlc_weather.weather import EXPECTED_UNITS
from tlc_weather.weather_source import HOURLY_VARS, month_bounds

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

    def metrics_for(self, run_id: str) -> list[StageMetric]:
        """Stage metric rows of one run, in write order."""
        rows = self.conn.execute(
            "SELECT run_id, stage, feed, month, status, rows_in, rows_out, size_bytes, "
            "duration_ms FROM ops.stage_metrics WHERE run_id = ? ORDER BY id",
            [run_id],
        ).fetchall()
        return [StageMetric(*row) for row in rows]


@pytest.fixture
def wh(tmp_path: Path) -> Iterator[Warehouse]:
    conn = db.connect(":memory:")
    yield Warehouse(conn, Ledger(conn), StageMetrics(conn), tmp_path / "raw")
    conn.close()


def weather_doc(
    month: str = "2024-01", hours: int | None = None, start: str | None = None
) -> dict[str, Any]:
    """A valid Open-Meteo archive response for `month` (UTC, hourly); override to break it."""
    first, last = month_bounds(month)
    n = hours if hours is not None else ((last - first).days + 1) * 24
    t0 = datetime.fromisoformat(start) if start else datetime(first.year, first.month, 1)
    times = [(t0 + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(n)]
    hourly: dict[str, list[Any]] = {"time": times}
    for var in HOURLY_VARS:
        hourly[var] = [3 if var == "weather_code" else float(i % 10) for i in range(n)]
    return {
        "latitude": 40.808434,
        "longitude": -74.0199,
        "timezone": "GMT",
        "hourly_units": {"time": "iso8601", **EXPECTED_UNITS},
        "hourly": hourly,
    }


def yellow_parquet(tmp: Path, month: str = "2024-01", n: int = 5) -> bytes:
    """n (default 5) valid yellow trips on the 15th of `month` as parquet bytes (TLC names)."""
    return _trips_parquet(tmp / f"y_{month}_{n}.parquet", month, "tpep", n)


def green_parquet(tmp: Path, month: str = "2024-01") -> bytes:
    """Three valid green trips on the 15th of `month` (lpep_* names, green-only trip_type)."""
    return _trips_parquet(tmp / f"g_{month}.parquet", month, "lpep", 3, ", 1::BIGINT AS trip_type")


def _trips_parquet(path: Path, month: str, prefix: str, n: int, extra: str = "") -> bytes:
    duckdb.connect().execute(
        f"""COPY (
            SELECT 1::INTEGER AS VendorID,
                   TIMESTAMP '{month}-15 08:00' + to_minutes(range) AS {prefix}_pickup_datetime,
                   TIMESTAMP '{month}-15 08:20' + to_minutes(range) AS {prefix}_dropoff_datetime,
                   2.0 AS trip_distance, 1::INTEGER AS PULocationID, 2::INTEGER AS DOLocationID,
                   10.0::DOUBLE AS fare_amount, 1::BIGINT AS payment_type,
                   2.0::DOUBLE AS tip_amount, 12.0::DOUBLE AS total_amount,
                   1::BIGINT AS passenger_count{extra}
            FROM range({n})
        ) TO '{path}' (FORMAT parquet)"""
    )
    return path.read_bytes()
