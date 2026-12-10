"""core.run_month / transform / status against a real file warehouse, HTTP faked."""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb
import httpx
import pytest
import respx
from conftest import green_parquet, weather_doc, yellow_parquet
from fsspec.implementations.local import LocalFileSystem

from tlc_weather import core, db
from tlc_weather.contracts import load_contract
from tlc_weather.ledger import Status
from tlc_weather.tlc_source import TlcSource
from tlc_weather.weather_source import OpenMeteoSource

REPO = Path(__file__).resolve().parents[1]
CONTRACTS = {f: load_contract(REPO / "contracts" / f"{f}.yaml") for f in ("yellow", "green")}
TLC = "https://tlc.example/trip-data"
OM = "https://om.example/v1/archive"


@dataclass
class Env:
    tmp: Path
    http: respx.MockRouter
    today: date = date(2024, 4, 1)

    @property
    def warehouse(self) -> Path:
        return self.tmp / "warehouse.duckdb"

    def tlc(self, feed: str = "yellow") -> TlcSource:
        return TlcSource(feed, httpx.Client(), base_url=TLC)

    def weather(self) -> OpenMeteoSource:
        return OpenMeteoSource(httpx.Client(), today=lambda: self.today, base_url=OM)

    def publish_yellow(self, body: bytes) -> respx.Route:
        """Yellow 2024-01 with `body`; green 2024-01 valid unless published otherwise."""
        self.publish("green", green_parquet(self.tmp))
        return self.publish("yellow", body)

    def publish(self, feed: str, body: bytes, etag: str = '"v1"') -> respx.Route:
        url = self.tlc(feed).url("2024-01")
        headers = {"ETag": etag, "Content-Length": str(len(body))}
        self.http.head(url).respond(200, headers=headers)
        return self.http.get(url).respond(200, content=body)

    def publish_weather(self, month: str) -> respx.Route:
        body = json.dumps(weather_doc(month)).encode()
        return self.http.get(self.weather().url(month)).respond(200, content=body)

    def run(self, run_id: str) -> list[core.UnitResult]:
        conn = db.connect(str(self.warehouse))
        try:
            return core.run_month(
                conn,
                "2024-01",
                run_id,
                raw_root=str(self.tmp / "raw"),
                tlc=[core.TlcFeed(CONTRACTS[f], self.tlc(f)) for f in ("yellow", "green")],
                weather=self.weather(),
                fs=LocalFileSystem(),
            )
        finally:
            conn.close()

    def query(self, sql: str) -> list[tuple[object, ...]]:
        conn = duckdb.connect(str(self.warehouse))
        try:
            return conn.execute(sql).fetchall()
        finally:
            conn.close()


@pytest.fixture
def env(tmp_path: Path) -> Iterator[Env]:
    with respx.mock(assert_all_called=False) as router:
        yield Env(tmp_path, router)


def _by_unit(results: list[core.UnitResult]) -> dict[tuple[str, str], Status | None]:
    return {(r.feed, r.month): r.status for r in results}


def test_run_month_loads_yellow_green_and_weather_m_and_m_plus_1(env: Env) -> None:
    env.publish_yellow(yellow_parquet(env.tmp))
    env.publish_weather("2024-01")
    env.publish_weather("2024-02")

    results = env.run("r1")

    assert _by_unit(results) == {
        ("yellow", "2024-01"): Status.LOADED,
        ("green", "2024-01"): Status.LOADED,
        ("weather", "2024-01"): Status.LOADED,
        ("weather", "2024-02"): Status.LOADED,
    }
    assert not any(r.failed for r in results)
    assert env.query("SELECT count(*) FROM raw.yellow_trips") == [(5,)]
    assert env.query("SELECT count(*), any_value(trip_type) FROM raw.green_trips") == [(3, 1)]
    assert env.query("SELECT count(*) FROM raw.weather_hourly") == [(31 * 24 + 29 * 24,)]


def test_rerun_is_a_no_op(env: Env) -> None:
    get_yellow = env.publish_yellow(yellow_parquet(env.tmp))
    get_jan = env.publish_weather("2024-01")
    env.publish_weather("2024-02")
    env.run("r1")

    results = env.run("r2")

    assert set(_by_unit(results).values()) == {Status.LOADED}
    assert (get_yellow.call_count, get_jan.call_count) == (1, 1)
    assert env.query("SELECT count(*) FROM raw.yellow_trips") == [(5,)]


def test_republished_month_replaces_raw(env: Env) -> None:
    """TLC re-issues a month (new ETag): the next run downloads it and replaces the rows."""
    env.publish_yellow(yellow_parquet(env.tmp))
    env.publish_weather("2024-01")
    env.publish_weather("2024-02")
    env.run("r1")
    env.publish("yellow", yellow_parquet(env.tmp, n=2), etag='"v2"')

    results = env.run("r2")

    assert _by_unit(results)[("yellow", "2024-01")] is Status.LOADED
    assert env.query("SELECT count(*), any_value(_run_id) FROM raw.yellow_trips") == [(2, "r2")]
    assert env.query("SELECT etag FROM ops.ledger WHERE feed = 'yellow'") == [('"v2"',)]


def test_failed_month_succeeds_on_next_run(env: Env) -> None:
    get = env.publish_yellow(yellow_parquet(env.tmp))
    get.mock(
        side_effect=[httpx.ReadError("reset"), httpx.Response(200, content=yellow_parquet(env.tmp))]
    )
    env.publish_weather("2024-01")
    env.publish_weather("2024-02")
    first = env.run("r1")

    second = env.run("r2")

    assert _by_unit(first)[("yellow", "2024-01")] is Status.FAILED
    assert _by_unit(second)[("yellow", "2024-01")] is Status.LOADED
    assert env.query("SELECT status, attempts, error FROM ops.ledger WHERE feed = 'yellow'") == [
        ("loaded", 1, None)
    ]
    assert env.query("SELECT count(*) FROM raw.yellow_trips") == [(5,)]


def test_next_month_weather_not_published_is_not_a_failure(env: Env) -> None:
    env.today = date(2024, 2, 20)  # Jan published (Jan 31 + 5d), Feb not yet
    env.publish_yellow(yellow_parquet(env.tmp))
    env.publish_weather("2024-01")

    results = env.run("r1")

    assert _by_unit(results)[("weather", "2024-02")] is None
    assert not any(r.failed for r in results)


def test_discovery_error_is_contained_and_run_continues(env: Env) -> None:
    env.http.head(env.tlc().url("2024-01")).mock(side_effect=httpx.ConnectError("down"))
    env.publish("green", green_parquet(env.tmp))
    env.publish_weather("2024-01")
    env.publish_weather("2024-02")

    results = env.run("r1")

    [yellow] = [r for r in results if r.feed == "yellow"]
    assert yellow.failed
    assert yellow.error is not None and "ConnectError" in yellow.error
    assert _by_unit(results)[("weather", "2024-01")] is Status.LOADED
    assert _by_unit(results)[("green", "2024-01")] is Status.LOADED  # other feeds still run
    assert env.query(
        "SELECT status FROM ops.stage_metrics WHERE feed = 'yellow' AND stage = 'ingest'"
    ) == [("error",)]


def test_failed_unit_is_reported_failed(env: Env) -> None:
    env.publish_yellow(b"not parquet")
    env.publish_weather("2024-01")
    env.publish_weather("2024-02")

    results = env.run("r1")

    [yellow] = [r for r in results if r.feed == "yellow"]
    assert (yellow.status, yellow.failed) == (Status.FAILED, True)


@pytest.mark.parametrize("bad", ["2024-13", "2024-1", "24-01", "abc", "2024-00"])
def test_parse_month_rejects_bad_input(bad: str) -> None:
    with pytest.raises(ValueError, match="YYYY-MM"):
        core.parse_month(bad)


def test_next_month_rolls_year() -> None:
    assert core.next_month("2024-12") == "2025-01"


def test_status_reports_ledger_and_raw_counts(env: Env) -> None:
    env.publish_yellow(yellow_parquet(env.tmp))
    env.publish_weather("2024-01")
    env.publish_weather("2024-02")
    env.run("r1")

    conn = db.connect(str(env.warehouse))
    report = core.status(conn)
    conn.close()

    units = {(u.feed, u.month): (u.status, u.raw_rows) for u in report.units}
    assert units == {
        ("weather", "2024-01"): (Status.LOADED, 744),
        ("weather", "2024-02"): (Status.LOADED, 696),
        ("yellow", "2024-01"): (Status.LOADED, 5),
        ("green", "2024-01"): (Status.LOADED, 3),
    }
    assert report.latest_loaded == {"green": "2024-01", "weather": "2024-02", "yellow": "2024-01"}


def test_status_survives_ledger_feed_without_raw_table(tmp_path: Path) -> None:
    """E.g. a feed dropped from config or not migrated yet: show it, raw rows unknown."""
    conn = db.connect(str(tmp_path / "w.duckdb"))
    conn.execute(
        "INSERT INTO ops.ledger (feed, month, status, source_url, run_id) "
        "VALUES ('fhvhv', '2024-01', 'failed', 'u', 'r')"
    )

    [unit] = core.status(conn).units
    conn.close()

    assert (unit.feed, unit.status, unit.raw_rows) == ("fhvhv", Status.FAILED, None)


def test_tlc_feed_rejects_contract_source_mismatch() -> None:
    with pytest.raises(ValueError, match="does not match"):
        core.TlcFeed(CONTRACTS["green"], TlcSource("yellow", httpx.Client()))


def test_transform_builds_mart(env: Env) -> None:
    env.publish_yellow(yellow_parquet(env.tmp))
    env.publish_weather("2024-01")
    env.publish_weather("2024-02")
    env.run("r1")

    assert core.transform(env.warehouse, REPO / "transform", env.tmp / "dbt") is True

    [(rides, hours)] = env.query("SELECT sum(rides), count(*) FROM marts.rides_weather_hourly")
    assert (rides, hours) == (5 + 3, 31 * 24)  # full January incl. last 5 local hours from Feb file


def _locked(*args: object, **kwargs: object) -> duckdb.DuckDBPyConnection:
    raise duckdb.IOException('Could not set lock on file "warehouse.duckdb"')


def test_transform_result_survives_unwritable_metric(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another process grabbing the warehouse after dbt must not turn success into an error."""
    monkeypatch.setattr(core, "transform", lambda *a, **k: True)
    monkeypatch.setattr(db, "connect", _locked)

    assert core.run_transform(
        tmp_path / "w.duckdb", tmp_path, tmp_path, run_id="r", month="2024-01"
    )


def test_transform_exception_survives_unwritable_metric(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupted(*args: object, **kwargs: object) -> bool:
        raise KeyboardInterrupt

    monkeypatch.setattr(core, "transform", interrupted)
    monkeypatch.setattr(db, "connect", _locked)

    with pytest.raises(KeyboardInterrupt):
        core.run_transform(tmp_path / "w.duckdb", tmp_path, tmp_path, run_id="r", month="2024-01")


def test_transform_relative_work_dir_is_relative_to_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """dbt resolves relative paths against the project dir; artifacts must land under cwd."""
    db.connect(str(tmp_path / "w.duckdb")).close()
    monkeypatch.chdir(tmp_path)

    core.transform(tmp_path / "w.duckdb", REPO / "transform", Path("logs/dbt"))

    assert (tmp_path / "logs/dbt/target/run_results.json").exists()
