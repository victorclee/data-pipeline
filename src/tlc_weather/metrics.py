"""Per-stage run metrics in ops.stage_metrics: one row per (run, stage, feed, month).

Every recorded metric is also emitted as a `stage.done` structlog event, so a step
cannot write one without the other.
"""

import logging
from dataclasses import asdict, dataclass

import duckdb
import structlog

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
