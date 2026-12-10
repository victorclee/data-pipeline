"""Pipeline facade: the few functions the CLI (and later Dagster) call. Plain functions.

run_month: each TLC feed (yellow, green) M + weather M and M+1 (M's last local hours live
in M+1's UTC file), each feed/month as an independent unit: one unit's network/IO error is
logged and reported, the others still run.
"""

import logging
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from pathlib import Path

import duckdb
import httpx
import structlog
from dbt.cli.main import dbtRunner
from fsspec import AbstractFileSystem

from tlc_weather import db
from tlc_weather import weather as wx
from tlc_weather.contracts import Contract
from tlc_weather.ingest import ingest_month
from tlc_weather.ledger import Ledger, Status
from tlc_weather.load import load_month, raw_table
from tlc_weather.metrics import StageMetric, StageMetrics
from tlc_weather.runs import Run, recent_runs
from tlc_weather.sources import Source
from tlc_weather.validate import validate_month

log = structlog.get_logger()

# Each needs contracts/<feed>.yaml, a raw.<feed>_trips migration and an entry in the dbt var
# tlc_feeds (transform/dbt_project.yml).
TLC_FEEDS = ("yellow", "green")

_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
# Errors a unit can hit for outside reasons (network, disk, DB I/O). Anything else is a bug
# and should crash the run loudly.
_CONTAINED = (httpx.HTTPError, OSError, duckdb.Error)


def parse_month(text: str) -> str:
    if not _MONTH.match(text):
        raise ValueError(f"month must be YYYY-MM, got {text!r}")
    return text


def month_range(start: str, end: str) -> list[str]:
    """Every month from start to end inclusive."""
    start, end = parse_month(start), parse_month(end)
    if start > end:
        raise ValueError(f"--from {start} is after --to {end}")
    months = [start]
    while months[-1] < end:
        months.append(next_month(months[-1]))
    return months


def next_month(month: str) -> str:
    year, mon = (int(p) for p in month.split("-"))
    return f"{year + mon // 12}-{mon % 12 + 1:02d}"


@dataclass(frozen=True)
class TlcFeed:
    """A TLC feed's contract and source, paired once so they cannot disagree."""

    contract: Contract
    source: Source

    def __post_init__(self) -> None:
        if self.contract.feed != self.source.feed:
            raise ValueError(
                f"contract {self.contract.feed!r} does not match source {self.source.feed!r}"
            )


@dataclass(frozen=True)
class UnitResult:
    feed: str
    month: str
    status: Status | None  # None = not published (or errored before the ledger knew it)
    error: str | None = None

    @property
    def failed(self) -> bool:
        return self.error is not None or self.status is Status.FAILED


def _run_unit(feed: str, month: str, steps: list[Callable[[], Status | None]]) -> UnitResult:
    status: Status | None = None
    try:
        for step in steps:
            status = step()
    except _CONTAINED as exc:
        error = f"{type(exc).__name__}: {exc}"
        log.error("unit.error", feed=feed, month=month, error=error)
        return UnitResult(feed, month, None, error)
    if status is None:
        log.info("unit.unpublished", feed=feed, month=month)
    return UnitResult(feed, month, status)


def run_month(
    conn: duckdb.DuckDBPyConnection,
    month: str,
    run_id: str,
    *,
    raw_root: str,
    tlc: list[TlcFeed],
    weather: Source,
    fs: AbstractFileSystem,
) -> list[UnitResult]:
    month = parse_month(month)
    ledger, metrics = Ledger(conn), StageMetrics(conn)

    results = [
        _run_unit(
            f.source.feed,
            month,
            [
                partial(ingest_month, f.source, ledger, metrics, fs, raw_root, month, run_id),
                partial(validate_month, conn, f.contract, ledger, metrics, raw_root, month, run_id),
                partial(load_month, conn, f.contract, ledger, metrics, raw_root, month, run_id),
            ],
        )
        for f in tlc
    ]
    for wm in (month, next_month(month)):
        results.append(
            _run_unit(
                weather.feed,
                wm,
                [
                    partial(ingest_month, weather, ledger, metrics, fs, raw_root, wm, run_id),
                    partial(wx.validate_weather_month, conn, ledger, metrics, raw_root, wm, run_id),
                    partial(wx.load_weather_month, conn, ledger, metrics, raw_root, wm, run_id),
                ],
            )
        )
    return results


def transform(warehouse: Path, project_dir: Path, work_dir: Path) -> bool:
    """dbt build (models + tests) against `warehouse`. Close other connections first."""
    work_dir = work_dir.absolute()  # dbt would resolve a relative path against project_dir
    previous = os.environ.get("TLC_WAREHOUSE")
    os.environ["TLC_WAREHOUSE"] = str(warehouse)
    try:
        result = dbtRunner().invoke(
            [
                "build",
                "--project-dir",
                str(project_dir),
                "--profiles-dir",
                str(project_dir),
                "--target-path",
                str(work_dir / "target"),
                "--log-path",
                str(work_dir / "logs"),
                "--quiet",
            ]
        )
    finally:
        if previous is None:
            os.environ.pop("TLC_WAREHOUSE", None)
        else:
            os.environ["TLC_WAREHOUSE"] = previous
    log.log(
        logging.INFO if result.success else logging.ERROR, "transform.done", success=result.success
    )
    return bool(result.success)


def run_transform(
    warehouse: Path, project_dir: Path, work_dir: Path, *, run_id: str, month: str
) -> bool:
    """transform() plus its ops.stage_metrics row (feed `dbt`), written once dbt is done
    with the warehouse. Records `error` and re-raises if transform raises. If the row can't
    be written (warehouse locked by another process) it is logged and the result stands."""
    started = time.monotonic()
    label = "error"
    try:
        ok = transform(warehouse, project_dir, work_dir)
        label = "ok" if ok else "failed"
        return ok
    finally:
        metric = StageMetric(
            run_id=run_id,
            stage="transform",
            feed="dbt",
            month=month,
            status=label,
            duration_ms=int((time.monotonic() - started) * 1000),
        )
        try:  # best effort: never replace dbt's result with a metric-write error
            conn = db.connect(str(warehouse))
            try:
                StageMetrics(conn).record(metric)
            finally:
                conn.close()
        except duckdb.Error as exc:
            log.error("transform.metric_not_written", error=str(exc), status=label)


@dataclass(frozen=True)
class UnitStatus:
    feed: str
    month: str
    status: Status
    attempts: int
    raw_rows: int | None  # what raw actually holds; the ledger shows the latest attempt
    run_id: str
    error: str | None
    note: str | None


@dataclass(frozen=True)
class StatusReport:
    units: list[UnitStatus]
    runs: list[Run]
    latest_loaded: dict[str, str]


# Feed -> raw table that `status` counts. Explicit, so a ledger feed with no table (dropped
# from config, not migrated yet) shows unknown raw rows instead of crashing status.
RAW_TABLES = {f: raw_table(f) for f in TLC_FEEDS} | {wx.FEED: wx.RAW_TABLE}


def status(conn: duckdb.DuckDBPyConnection) -> StatusReport:
    ledger = conn.execute(
        "SELECT feed, month, status, attempts, run_id, error, note "
        "FROM ops.ledger ORDER BY feed, month"
    ).fetchall()
    counts: dict[tuple[str, str], int] = {}
    for feed in sorted({row[0] for row in ledger} & RAW_TABLES.keys()):
        for month, n in conn.execute(
            f"SELECT month, count(*) FROM {RAW_TABLES[feed]} GROUP BY month"
        ).fetchall():
            counts[(feed, month)] = int(n)
    units = [
        UnitStatus(
            feed=f,
            month=m,
            status=Status(s),
            attempts=a,
            raw_rows=counts.get((f, m)),
            run_id=r,
            error=e,
            note=n,
        )
        for f, m, s, a, r, e, n in ledger
    ]
    latest = {
        u.feed: u.month for u in units if u.status is Status.LOADED
    }  # ordered by month, so the last write per feed wins
    return StatusReport(units=units, runs=recent_runs(conn), latest_loaded=latest)
