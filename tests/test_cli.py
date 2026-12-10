"""End to end through the CLI: real DuckDB file, real dbt, HTTP faked at the real URLs."""

import json
import re
from collections.abc import Iterator
from pathlib import Path

import duckdb
import httpx
import pytest
import respx
from conftest import green_parquet, weather_doc, yellow_parquet
from typer.testing import CliRunner

from tlc_weather import core, db
from tlc_weather.cli import app
from tlc_weather.logconfig import reset_logging
from tlc_weather.tlc_source import TlcSource
from tlc_weather.weather_source import OpenMeteoSource

REPO = Path(__file__).resolve().parents[1]
runner = CliRunner()


@pytest.fixture(autouse=True)
def _reset_logging() -> Iterator[None]:
    yield
    reset_logging()


@pytest.fixture
def http() -> Iterator[respx.MockRouter]:
    """Publish yellow 2024-01 and weather 2024-01/02 at the real upstream URLs."""
    with respx.mock(assert_all_called=False) as router:
        yield router


def _publish_all(http: respx.MockRouter, tmp: Path, yellow: bytes | None = None) -> respx.Route:
    """Yellow (`yellow` overrides its body), green, weather 2024-01/02. Returns yellow's GET."""
    routes = _publish_month(http, tmp, "2024-01", yellow)
    _publish_weather(http, "2024-02")
    return routes["yellow"]


def _publish_month(
    http: respx.MockRouter, tmp: Path, month: str, yellow: bytes | None = None
) -> dict[str, respx.Route]:
    """Yellow + green trip files and weather for `month`. Returns GET routes by feed."""
    routes = {}
    for feed, body in (
        ("green", green_parquet(tmp, month)),
        ("yellow", yellow if yellow is not None else yellow_parquet(tmp, month)),
    ):
        url = TlcSource(feed, httpx.Client()).url(month)
        http.head(url).respond(200, headers={"ETag": '"v1"', "Content-Length": str(len(body))})
        routes[feed] = http.get(url).respond(200, content=body)
    routes["weather"] = _publish_weather(http, month)
    return routes


def _publish_weather(http: respx.MockRouter, month: str) -> respx.Route:
    url = OpenMeteoSource(httpx.Client()).url(month)
    return http.get(url).respond(200, content=json.dumps(weather_doc(month)).encode())


def _paths(tmp: Path) -> list[str]:
    return _args(tmp)[1:]


def _args(tmp: Path, *extra: str) -> list[str]:
    return [
        "run",
        *extra,
        "--data-dir",
        str(tmp / "data"),
        "--warehouse",
        str(tmp / "warehouse.duckdb"),
        "--log-dir",
        str(tmp / "logs"),
        "--project-dir",
        str(REPO),
        "--request-interval",
        "0",
    ]


def _line(out: str, *cells: str) -> bool:
    return re.search(r"\s+".join(map(re.escape, cells)), out) is not None


def _q(tmp: Path, sql: str) -> list[tuple[object, ...]]:
    conn = duckdb.connect(str(tmp / "warehouse.duckdb"))
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def test_run_end_to_end_exit_0(tmp_path: Path, http: respx.MockRouter) -> None:
    _publish_all(http, tmp_path)

    result = runner.invoke(app, _args(tmp_path, "--month", "2024-01"))

    assert result.exit_code == 0, result.output
    assert _line(result.output, "yellow", "2024-01", "loaded")
    assert _line(result.output, "green", "2024-01", "loaded")
    assert _q(tmp_path, "SELECT status, git_sha IS NOT NULL FROM ops.runs") == [("ok", True)]
    assert _q(tmp_path, "SELECT sum(rides) FROM marts.rides_weather_hourly") == [(5 + 3,)]
    assert _q(
        tmp_path, "SELECT feed, month, status FROM ops.stage_metrics WHERE stage = 'transform'"
    ) == [("dbt", "2024-01", "ok")]
    [log_file] = (tmp_path / "logs").glob("run_*.jsonl")
    events = [json.loads(line)["event"] for line in log_file.read_text().splitlines()]
    assert "stage.done" in events and "transform.done" in events


def test_second_run_downloads_nothing(tmp_path: Path, http: respx.MockRouter) -> None:
    get = _publish_all(http, tmp_path)
    runner.invoke(app, _args(tmp_path, "--month", "2024-01", "--skip-transform"))

    result = runner.invoke(app, _args(tmp_path, "--month", "2024-01", "--skip-transform"))

    assert result.exit_code == 0, result.output
    assert get.call_count == 1
    assert _q(tmp_path, "SELECT count(*) FROM raw.yellow_trips") == [(5,)]


def test_failed_unit_exits_1_and_marks_run_failed(tmp_path: Path, http: respx.MockRouter) -> None:
    _publish_all(http, tmp_path, yellow=b"not parquet")

    result = runner.invoke(app, _args(tmp_path, "--month", "2024-01", "--skip-transform"))

    assert result.exit_code == 1
    assert _line(result.output, "yellow", "2024-01", "failed")
    [(status, error)] = _q(tmp_path, "SELECT status, error FROM ops.runs")
    assert status == "failed" and "yellow 2024-01" in str(error)


def test_transform_crash_marks_run_error(
    tmp_path: Path, http: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _publish_all(http, tmp_path)

    def crash(*args: object, **kwargs: object) -> bool:
        raise KeyboardInterrupt

    monkeypatch.setattr(core, "transform", crash)

    runner.invoke(app, _args(tmp_path, "--month", "2024-01"))

    assert _q(tmp_path, "SELECT status, error FROM ops.runs") == [("error", "KeyboardInterrupt: ")]
    assert _q(tmp_path, "SELECT status FROM ops.stage_metrics WHERE stage = 'transform'") == [
        ("error",)
    ]


def test_crash_with_locked_warehouse_keeps_original_exception(
    tmp_path: Path, http: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _publish_all(http, tmp_path)

    def crash(*args: object, **kwargs: object) -> bool:
        def locked(*a: object, **k: object) -> None:
            raise duckdb.IOException("Could not set lock")

        monkeypatch.setattr(db, "connect", locked)  # warehouse grabbed by another process
        raise RuntimeError("dbt blew up")

    monkeypatch.setattr(core, "transform", crash)

    result = runner.invoke(app, _args(tmp_path, "--month", "2024-01"))

    assert isinstance(result.exception, RuntimeError)  # not the lock's IOException


def test_bad_month_is_usage_error(tmp_path: Path) -> None:
    result = runner.invoke(app, _args(tmp_path, "--month", "2024-13"))

    assert result.exit_code == 2
    assert "YYYY-MM" in result.output
    assert not (tmp_path / "warehouse.duckdb").exists()


def test_status_shows_units_raw_rows_and_runs(tmp_path: Path, http: respx.MockRouter) -> None:
    _publish_all(http, tmp_path)
    runner.invoke(app, _args(tmp_path, "--month", "2024-01", "--skip-transform"))

    result = runner.invoke(app, ["status", "--warehouse", str(tmp_path / "warehouse.duckdb")])

    assert result.exit_code == 0, result.output
    out = result.output
    assert _line(out, "yellow", "2024-01", "loaded", "5")
    assert _line(out, "weather", "2024-02", "loaded", "696")
    assert _line(out, "green", "2024-01", "loaded", "3")
    assert "latest loaded: green 2024-01, weather 2024-02, yellow 2024-01" in out
    assert "ok" in out.split("recent runs")[1]


def test_backfill_loads_every_month_then_builds_once(
    tmp_path: Path, http: respx.MockRouter
) -> None:
    routes = {m: _publish_month(http, tmp_path, m) for m in ("2024-01", "2024-02", "2024-03")}

    result = runner.invoke(
        app, ["backfill", "--from", "2024-01", "--to", "2024-02", *_paths(tmp_path)]
    )

    assert result.exit_code == 0, result.output
    assert _q(tmp_path, "SELECT month, count(*) FROM raw.yellow_trips GROUP BY 1 ORDER BY 1") == [
        ("2024-01", 5),
        ("2024-02", 5),
    ]
    assert routes["2024-02"]["weather"].call_count == 1  # Jan's M+1, then skipped as Feb's M
    assert _q(
        tmp_path, "SELECT month, status FROM ops.stage_metrics WHERE stage = 'transform'"
    ) == [("2024-01..2024-02", "ok")]
    assert _q(tmp_path, "SELECT command, status FROM ops.runs") == [
        ("backfill --from 2024-01 --to 2024-02", "ok")
    ]
    assert _q(tmp_path, "SELECT sum(rides) FROM marts.rides_weather_hourly") == [(2 * (5 + 3),)]


def test_backfill_is_resumable(tmp_path: Path, http: respx.MockRouter) -> None:
    """A rerun after a crash or a partial backfill downloads only what is not loaded."""
    routes = {m: _publish_month(http, tmp_path, m) for m in ("2024-01", "2024-02", "2024-03")}
    args = ["--to", "2024-02", "--skip-transform", *_paths(tmp_path)]
    first = runner.invoke(app, ["backfill", "--from", "2024-02", *args])
    assert first.exit_code == 0, first.output
    assert _q(
        tmp_path, "SELECT feed, status FROM ops.ledger WHERE month = '2024-02' ORDER BY 1"
    ) == [
        ("green", "loaded"),
        ("weather", "loaded"),
        ("yellow", "loaded"),
    ]

    result = runner.invoke(app, ["backfill", "--from", "2024-01", *args])

    assert result.exit_code == 0, result.output
    assert routes["2024-01"]["yellow"].call_count == 1
    assert routes["2024-02"]["yellow"].call_count == 1  # loaded by the first run, not again


@pytest.mark.parametrize(
    ("start", "end", "message"),
    [
        ("2024-02", "2024-01", "after"),
        ("2024-13", "2024-01", "YYYY-MM"),
        ("2024-01", "x", "YYYY-MM"),
    ],
)
def test_backfill_rejects_bad_range(tmp_path: Path, start: str, end: str, message: str) -> None:
    result = runner.invoke(app, ["backfill", "--from", start, "--to", end, *_paths(tmp_path)])

    assert result.exit_code == 2
    assert message in result.output
    assert not (tmp_path / "warehouse.duckdb").exists()


def test_negative_request_interval_is_a_usage_error(tmp_path: Path) -> None:
    args = [
        a for a in _args(tmp_path, "--month", "2024-01") if a not in ("--request-interval", "0")
    ]

    result = runner.invoke(app, [*args, "--request-interval", "-1"])

    assert result.exit_code == 2
    assert not (tmp_path / "warehouse.duckdb").exists()
