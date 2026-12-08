"""Weather validate + load steps: Open-Meteo JSON -> raw.weather_hourly (UTC, one row/hour)."""

import json
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

import duckdb

from tlc_weather.ledger import Ledger, Status
from tlc_weather.metrics import StageMetrics, StageOutcome, run_stage
from tlc_weather.sources import raw_path
from tlc_weather.weather_source import HOURLY_VARS, WEATHER_FILE, OpenMeteoSource, month_bounds

FEED = OpenMeteoSource.feed
EXPECTED_UNITS: dict[str, str] = {
    "temperature_2m": "°C",
    "precipitation": "mm",
    "rain": "mm",
    "snowfall": "cm",
    "wind_speed_10m": "km/h",
    "weather_code": "wmo code",
}
RAW_TABLE = "raw.weather_hourly"
_COLUMNS = ("time", *HOURLY_VARS)
_INSERT = (
    f"INSERT INTO {RAW_TABLE} (observed_at_utc, "
    + ", ".join(HOURLY_VARS)
    + ", grid_latitude, grid_longitude, month, _source_file, _run_id) VALUES ("
    + ", ".join("?" * (len(HOURLY_VARS) + 6))
    + ")"
)


def check_weather(doc: dict[str, Any], month: str) -> tuple[list[str], str | None]:
    """Return (errors, note). Errors fail the month; note records nulls."""
    errors: list[str] = []
    if doc.get("timezone") != "GMT":
        errors.append(f"timezone: expected GMT, got {doc.get('timezone')}")
    hourly = doc.get("hourly")
    if not isinstance(hourly, dict):
        return [*errors, "hourly: expected an object"], None
    missing = [c for c in _COLUMNS if c not in hourly]
    errors += [f"missing hourly variable: {c}" for c in missing]
    not_list = [c for c in _COLUMNS if c in hourly and not isinstance(hourly[c], list)]
    errors += [f"hourly {c}: expected a list" for c in not_list]
    if missing or not_list:
        return errors, None

    first, last = month_bounds(month)
    expected = ((last - first).days + 1) * 24
    times = hourly["time"]
    if len(times) != expected:
        errors.append(f"expected {expected} hours, got {len(times)}")
    elif any(len(hourly[c]) != expected for c in HOURLY_VARS):
        errors.append("hourly arrays differ in length")
    else:
        start = datetime(first.year, first.month, 1)
        want = [(start + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(expected)]
        if times != want:
            errors.append(f"time not hourly from {want[0]}")

    units = doc.get("hourly_units")
    if not isinstance(units, dict):
        units = {}
    for var, unit in EXPECTED_UNITS.items():
        if units.get(var) != unit:
            errors.append(f"{var}: expected unit {unit}, got {units.get(var)}")

    nulls = {v: sum(x is None for x in hourly[v]) for v in HOURLY_VARS}
    note = ", ".join(f"{v}={n}" for v, n in nulls.items() if n)
    return errors, (f"nulls: {note}" if note else None)


def _path(raw_root: str, month: str) -> str:
    return raw_path(raw_root, FEED, month, WEATHER_FILE)


def _read(path: str) -> dict[str, Any]:
    doc = json.loads(Path(path).read_text())
    if not isinstance(doc, dict):
        raise ValueError("top level is not an object")
    return doc


def validate_weather_month(
    conn: duckdb.DuckDBPyConnection,
    ledger: Ledger,
    metrics: StageMetrics,
    raw_root: str,
    month: str,
    run_id: str,
) -> Status | None:
    """Move a `downloaded` weather month to `validated` or `failed`."""
    body = partial(_validate, ledger, raw_root, month, run_id)
    return run_stage(metrics, run_id=run_id, stage="validate", feed=FEED, month=month, body=body)


def _validate(ledger: Ledger, raw_root: str, month: str, run_id: str) -> StageOutcome:
    entry = ledger.get(FEED, month)
    if entry is None or entry.status is not Status.DOWNLOADED:
        return StageOutcome(entry.status if entry else None, "skipped")
    try:
        doc = _read(_path(raw_root, month))
    except (OSError, ValueError) as exc:
        ledger.fail(FEED, month, run_id, f"unreadable json: {exc}")
        return StageOutcome(Status.FAILED, "failed")
    errors, note = check_weather(doc, month)
    if errors:
        ledger.fail(FEED, month, run_id, "; ".join(errors))
        return StageOutcome(Status.FAILED, "failed")
    ledger.advance(FEED, month, Status.VALIDATED, run_id, note=note)
    return StageOutcome(Status.VALIDATED, "validated")


def load_weather_month(
    conn: duckdb.DuckDBPyConnection,
    ledger: Ledger,
    metrics: StageMetrics,
    raw_root: str,
    month: str,
    run_id: str,
) -> Status | None:
    """Replace the month in raw.weather_hourly and mark it `loaded`, in one transaction."""
    body = partial(_load, conn, ledger, raw_root, month, run_id)
    return run_stage(metrics, run_id=run_id, stage="load", feed=FEED, month=month, body=body)


def _rows(doc: dict[str, Any], month: str, path: str, run_id: str) -> list[tuple[Any, ...]]:
    hourly = doc["hourly"]
    return [
        (
            datetime.fromisoformat(hourly["time"][i]),
            *(hourly[v][i] for v in HOURLY_VARS),
            doc.get("latitude"),
            doc.get("longitude"),
            month,
            path,
            run_id,
        )
        for i in range(len(hourly["time"]))
    ]


def _load(
    conn: duckdb.DuckDBPyConnection, ledger: Ledger, raw_root: str, month: str, run_id: str
) -> StageOutcome:
    entry = ledger.get(FEED, month)
    if entry is None or entry.status is not Status.VALIDATED:
        return StageOutcome(entry.status if entry else None, "skipped")
    path = _path(raw_root, month)
    try:
        doc = _read(path)
    except (OSError, ValueError) as exc:
        ledger.fail(FEED, month, run_id, f"load failed: {exc!r}")
        return StageOutcome(Status.FAILED, "failed")
    errors, _ = check_weather(doc, month)  # the file may have changed since validate
    if errors:
        ledger.fail(FEED, month, run_id, "load failed: file changed: " + "; ".join(errors))
        return StageOutcome(Status.FAILED, "failed")
    rows = _rows(doc, month, path, run_id)
    conn.begin()
    try:
        conn.execute(f"DELETE FROM {RAW_TABLE} WHERE month = ?", [month])
        conn.executemany(_INSERT, rows)
        ledger.advance(FEED, month, Status.LOADED, run_id, row_count=len(rows))
        conn.commit()
    except duckdb.Error as exc:
        conn.rollback()
        ledger.fail(FEED, month, run_id, f"load failed: {exc}")
        return StageOutcome(Status.FAILED, "failed", rows_in=len(rows))
    except BaseException:
        conn.rollback()  # never leave the txn open: later months reuse this connection
        raise
    return StageOutcome(Status.LOADED, "loaded", rows_in=len(rows), rows_out=len(rows))
