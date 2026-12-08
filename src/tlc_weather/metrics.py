"""Per-stage run metrics in ops.stage_metrics: one row per (run, stage, feed, month).

Every recorded metric is also emitted as a `stage.done` structlog event, so a step
cannot write one without the other.
"""

import logging
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass

import duckdb
import structlog

from tlc_weather.ledger import Status

log = structlog.get_logger()


@dataclass(frozen=True)
class StageMetric:
    run_id: str
    stage: str
    feed: str
    month: str
    status: str
    rows_in: int | None = None
    rows_out: int | None = None
    size_bytes: int | None = None
    duration_ms: int = 0


_COLUMNS = "run_id, stage, feed, month, status, rows_in, rows_out, size_bytes, duration_ms"


class StageMetrics:
    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn

    def record(self, m: StageMetric) -> None:
        self._conn.execute(
            f"INSERT INTO ops.stage_metrics ({_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                m.run_id,
                m.stage,
                m.feed,
                m.month,
                m.status,
                m.rows_in,
                m.rows_out,
                m.size_bytes,
                m.duration_ms,
            ],
        )
        level = logging.ERROR if m.status == "failed" else logging.INFO
        log.log(level, "stage.done", **asdict(m))

    def for_run(self, run_id: str) -> list[StageMetric]:
        rows = self._conn.execute(
            f"SELECT {_COLUMNS} FROM ops.stage_metrics WHERE run_id = ? ORDER BY id",
            [run_id],
        ).fetchall()
        return [StageMetric(*row) for row in rows]


@dataclass(frozen=True)
class StageOutcome:
    """What a step body reports back; run_stage turns it into a metric row."""

    status: Status | None
    label: str
    rows_in: int | None = None
    rows_out: int | None = None
    size_bytes: int | None = None


def run_stage(
    metrics: StageMetrics,
    *,
    run_id: str,
    stage: str,
    feed: str,
    month: str,
    body: Callable[[], StageOutcome],
) -> Status | None:
    """Time body(), record exactly one stage_metrics row, return the ledger status."""
    started = time.monotonic()
    out = body()
    metrics.record(
        StageMetric(
            run_id=run_id,
            stage=stage,
            feed=feed,
            month=month,
            status=out.label,
            rows_in=out.rows_in,
            rows_out=out.rows_out,
            size_bytes=out.size_bytes,
            duration_ms=int((time.monotonic() - started) * 1000),
        )
    )
    return out.status
