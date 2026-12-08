"""Validate step: check a downloaded file's schema against its feed contract."""

import time

import duckdb
import structlog

from tlc_weather.contracts import Contract, check_schema
from tlc_weather.ingest import raw_path
from tlc_weather.ledger import Ledger, Status
from tlc_weather.metrics import StageMetric, StageMetrics

STAGE = "validate"
log = structlog.get_logger()


def read_schema(conn: duckdb.DuckDBPyConnection, path: str) -> dict[str, str]:
    """Column -> DuckDB type from the parquet footer (no data scan).

    hive_partitioning off: else DuckDB adds a `month` column from the month=... folder.
    """
    quoted = path.replace("'", "''")
    rows = conn.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{quoted}', hive_partitioning = false)"
    ).fetchall()
    return {row[0]: row[1] for row in rows}


def validate_month(
    conn: duckdb.DuckDBPyConnection,
    contract: Contract,
    ledger: Ledger,
    metrics: StageMetrics,
    raw_root: str,
    month: str,
    run_id: str,
) -> Status | None:
    """Move a `downloaded` month to `validated` or `failed`.

    Other months are left alone: returns their status (None if never ingested).
    Unknown columns log a warning but still pass. Always writes one stage_metrics row.
    """
    started = time.monotonic()
    outcome, label = _validate(conn, contract, ledger, raw_root, month, run_id)
    metrics.record(
        StageMetric(
            run_id=run_id,
            stage=STAGE,
            feed=contract.feed,
            month=month,
            status=label,
            duration_ms=int((time.monotonic() - started) * 1000),
        )
    )
    return outcome


def _validate(
    conn: duckdb.DuckDBPyConnection,
    contract: Contract,
    ledger: Ledger,
    raw_root: str,
    month: str,
    run_id: str,
) -> tuple[Status | None, str]:
    feed = contract.feed
    entry = ledger.get(feed, month)
    if entry is None or entry.status is not Status.DOWNLOADED:
        return (entry.status if entry else None), "skipped"

    try:
        actual = read_schema(conn, raw_path(raw_root, feed, month))
    except duckdb.Error as exc:
        ledger.fail(feed, month, run_id, f"unreadable parquet: {exc}")
        return Status.FAILED, Status.FAILED.value

    result = check_schema(contract, actual)
    note = None
    if result.unknown:
        log.warning("schema_drift", feed=feed, month=month, columns=result.unknown)
        note = "schema_drift: " + ", ".join(result.unknown)
    if not result.ok:
        ledger.fail(feed, month, run_id, "; ".join(result.errors))
        return Status.FAILED, Status.FAILED.value

    ledger.advance(feed, month, Status.VALIDATED, run_id, note=note)
    return Status.VALIDATED, Status.VALIDATED.value
