import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pytest

from tlc_weather import db
from tlc_weather.ledger import Ledger, RemoteMeta, Status
from tlc_weather.metrics import StageMetrics
from tlc_weather.sources import raw_path
from tlc_weather.weather import (
    EXPECTED_UNITS,
    check_weather,
    load_weather_month,
    validate_weather_month,
)
from tlc_weather.weather_source import HOURLY_VARS

MONTH = "2024-01"
HOURS = 31 * 24


def doc(hours: int = HOURS, start: str = "2024-01-01T00:00") -> dict[str, Any]:
    t0 = datetime.fromisoformat(start)
    times = [(t0 + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(hours)]
    hourly: dict[str, list[Any]] = {"time": times}
    for var in HOURLY_VARS:
        hourly[var] = [3 if var == "weather_code" else float(i % 10) for i in range(hours)]
    return {
        "latitude": 40.808434,
        "longitude": -74.0199,
        "timezone": "GMT",
        "hourly_units": {"time": "iso8601", **EXPECTED_UNITS},
        "hourly": hourly,
    }


# --- pure checks -------------------------------------------------------------


def test_good_doc_has_no_errors() -> None:
    assert check_weather(doc(), MONTH) == ([], None)


def test_missing_variable() -> None:
    d = doc()
    del d["hourly"]["snowfall"]

    assert check_weather(d, MONTH)[0] == ["missing hourly variable: snowfall"]


def test_wrong_hour_count() -> None:
    errors, _ = check_weather(doc(hours=HOURS - 1), MONTH)

    assert "expected 744 hours, got 743" in errors


def test_times_must_start_at_month_start() -> None:
    errors, _ = check_weather(doc(start="2024-01-01T01:00"), MONTH)

    assert "time not hourly from 2024-01-01T00:00" in errors


def test_wrong_unit_fails() -> None:
    d = doc()
    d["hourly_units"]["snowfall"] = "inch"

    assert check_weather(d, MONTH)[0] == ["snowfall: expected unit cm, got inch"]


def test_non_utc_fails() -> None:
    d = doc()
    d["timezone"] = "America/New_York"

    assert check_weather(d, MONTH)[0] == ["timezone: expected GMT, got America/New_York"]


def test_nulls_are_a_note_not_an_error() -> None:
    d = doc()
    d["hourly"]["temperature_2m"][0] = None
    d["hourly"]["temperature_2m"][5] = None

    assert check_weather(d, MONTH) == ([], "nulls: temperature_2m=2")


# --- steps against a real warehouse --------------------------------------------


@dataclass
class Env:
    conn: duckdb.DuckDBPyConnection
    ledger: Ledger
    metrics: StageMetrics
    raw_root: Path

    @property
    def path(self) -> Path:
        return Path(raw_path(str(self.raw_root), "weather", MONTH, "open_meteo.json"))

    def downloaded(self, content: dict[str, Any] | bytes, run_id: str = "r1") -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        raw = content if isinstance(content, bytes) else json.dumps(content).encode()
        self.path.write_bytes(raw)
        self.ledger.register("weather", MONTH, RemoteMeta("https://om.example", None, None), run_id)
        self.ledger.advance("weather", MONTH, Status.DOWNLOADED, run_id, sha256="x")

    def validate(self, run_id: str = "r1") -> Status | None:
        args = (self.conn, self.ledger, self.metrics, str(self.raw_root), MONTH, run_id)
        return validate_weather_month(*args)

    def load(self, run_id: str = "r1") -> Status | None:
        args = (self.conn, self.ledger, self.metrics, str(self.raw_root), MONTH, run_id)
        return load_weather_month(*args)

    def entry_error(self) -> str | None:
        entry = self.ledger.get("weather", MONTH)
        assert entry is not None
        return entry.error


@pytest.fixture
def env(tmp_path: Path) -> Iterator[Env]:
    conn = db.connect(":memory:")
    yield Env(conn, Ledger(conn), StageMetrics(conn), tmp_path / "raw")
    conn.close()


def test_validate_good_file(env: Env) -> None:
    env.downloaded(doc())

    assert env.validate() is Status.VALIDATED
    [m] = env.metrics.for_run("r1")
    assert (m.stage, m.feed, m.status) == ("validate", "weather", "validated")


def test_validate_bad_file_fails_with_reasons(env: Env) -> None:
    d = doc(hours=10)
    d["hourly_units"]["rain"] = "inch"
    env.downloaded(d)

    assert env.validate() is Status.FAILED
    assert env.entry_error() == "expected 744 hours, got 10; rain: expected unit mm, got inch"


def test_validate_unparseable_json_fails(env: Env) -> None:
    env.downloaded(b"<html>rate limited</html>")

    assert env.validate() is Status.FAILED
    error = env.entry_error()
    assert error is not None and error.startswith("unreadable json:")


def test_validate_records_null_note(env: Env) -> None:
    d = doc()
    d["hourly"]["rain"][3] = None
    env.downloaded(d)

    env.validate()

    entry = env.ledger.get("weather", MONTH)
    assert entry is not None
    assert (entry.status, entry.note) == (Status.VALIDATED, "nulls: rain=1")


def test_load_inserts_one_row_per_hour(env: Env) -> None:
    env.downloaded(doc())
    env.validate()

    assert env.load() is Status.LOADED

    rows = env.conn.execute(
        "SELECT count(*), min(observed_at_utc), max(observed_at_utc), "
        "any_value(grid_latitude), any_value(month), any_value(_source_file) "
        "FROM raw.weather_hourly"
    ).fetchall()
    assert rows == [
        (
            HOURS,
            datetime(2024, 1, 1, 0, 0),
            datetime(2024, 1, 31, 23, 0),
            40.808434,
            MONTH,
            str(env.path),
        )
    ]
    first = env.conn.execute(
        "SELECT temperature_2m, weather_code FROM raw.weather_hourly ORDER BY observed_at_utc"
    ).fetchone()
    assert first == (0.0, 3)
    entry = env.ledger.get("weather", MONTH)
    assert entry is not None
    assert (entry.status, entry.row_count) == (Status.LOADED, HOURS)
    load_metric = [m for m in env.metrics.for_run("r1") if m.stage == "load"]
    assert [(m.rows_in, m.rows_out) for m in load_metric] == [(HOURS, HOURS)]


def test_load_keeps_nulls(env: Env) -> None:
    d = doc()
    d["hourly"]["rain"][0] = None
    env.downloaded(d)
    env.validate()

    env.load()

    assert env.conn.execute(
        "SELECT count(*) FROM raw.weather_hourly WHERE rain IS NULL"
    ).fetchone() == (1,)


def test_reload_replaces_month(env: Env) -> None:
    env.downloaded(doc())
    env.validate()
    env.load("r1")
    env.downloaded(doc(), run_id="r2")
    env.validate("r2")

    env.load("r2")

    assert env.conn.execute(
        "SELECT count(*), count(DISTINCT _run_id), any_value(_run_id) FROM raw.weather_hourly"
    ).fetchone() == (HOURS, 1, "r2")


def test_load_skips_month_not_validated(env: Env) -> None:
    env.downloaded(doc())

    assert env.load() is Status.DOWNLOADED
    [m] = env.metrics.for_run("r1")
    assert (m.stage, m.status) == ("load", "skipped")


def test_failed_reload_keeps_previous_rows(env: Env) -> None:
    env.downloaded(doc())
    env.validate()
    env.load("r1")
    bad = doc()
    bad["hourly"]["weather_code"][-1] = 2**40  # passes checks, overflows INTEGER mid-insert
    env.downloaded(bad, run_id="r2")
    env.validate("r2")

    assert env.load("r2") is Status.FAILED

    assert env.conn.execute(
        "SELECT count(*), any_value(_run_id) FROM raw.weather_hourly"
    ).fetchone() == (HOURS, "r1")
    error = env.entry_error()
    assert error is not None and error.startswith("load failed:")


def test_load_with_file_gone_fails_not_crashes(env: Env) -> None:
    env.downloaded(doc())
    env.validate()
    env.path.unlink()

    assert env.load() is Status.FAILED
    error = env.entry_error()
    assert error is not None and error.startswith("load failed:")
