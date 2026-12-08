"""dbt build against a tiny migrated warehouse: staging + mart + dbt tests, no network."""

from collections.abc import Iterator
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from tlc_weather import core, db

REPO = Path(__file__).resolve().parents[1]
PROJECT = REPO / "transform"


def _seed_raw(conn: duckdb.DuckDBPyConnection) -> None:
    # Weather in UTC. Jan 1 04 UTC = Dec 31 23 local (Dec trips not loaded).
    # Jan 1 05-07 UTC = 00-02 local (EST). Nov 3 05+06 UTC = 01 local twice (no Nov trips).
    conn.execute(
        """
        INSERT INTO raw.weather_hourly
            (observed_at_utc, temperature_2m, precipitation, rain, snowfall,
             wind_speed_10m, weather_code, month, _run_id)
        VALUES
            ('2024-01-01 04:00', 0.0, 0.0, 0.0, 0.0, 10.0, 1, '2024-01', 'r'),
            ('2024-01-01 05:00', 1.0, 0.0, 0.0, 0.0, 10.0, 1, '2024-01', 'r'),
            ('2024-01-01 06:00', 2.0, 0.5, 0.5, 0.0, 12.0, 61, '2024-01', 'r'),
            ('2024-01-01 07:00', 3.0, 0.0, 0.0, 0.0, 14.0, 3, '2024-01', 'r'),
            ('2024-11-03 05:00', 10.0, 1.0, 1.0, 0.0, 5.0, 61, '2024-11', 'r'),
            ('2024-11-03 06:00', 20.0, 2.0, 2.0, 0.0, 7.0, 63, '2024-11', 'r')
        """
    )
    # Rest of local January (to Feb 1 05 UTC), so the every-hour test sees a full month.
    conn.execute(
        """
        INSERT INTO raw.weather_hourly
            (observed_at_utc, temperature_2m, precipitation, rain, snowfall,
             wind_speed_10m, weather_code, month, _run_id)
        SELECT t, 5.0, 0.0, 0.0, 0.0, 10.0, 1, '2024-01', 'r'
        FROM range(TIMESTAMP '2024-01-01 08:00', TIMESTAMP '2024-02-01 05:00', INTERVAL 1 HOUR) g(t)
        """
    )
    # Trips in naive NYC local time (as TLC publishes them).
    conn.execute(
        """
        INSERT INTO raw.yellow_trips
            (pickup_at, dropoff_at, pu_location_id, do_location_id, trip_distance,
             fare_amount, tip_amount, total_amount, payment_type, month, _run_id)
        VALUES
            ('2024-01-01 00:10', '2024-01-01 00:40', 1, 2, 5.0, 10.0, 2.0, 12.0, 1, '2024-01', 'r'),
            ('2024-01-01 00:40', '2024-01-01 00:50', 1, 2, 1.0, 20.0, 4.0, 24.0, 1, '2024-01', 'r'),
            ('2024-01-01 01:05', '2024-01-01 01:20', 1, 2, 2.0, 15.0, 0.0, 15.0, 2, '2024-01', 'r'),
            ('2002-12-31 23:00', '2002-12-31 23:30', 1, 2, 2.0, 15.0, 0.0, 15.0, 2, '2024-01', 'r')
        """
    )


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Iterator[duckdb.DuckDBPyConnection]:
    tmp = tmp_path_factory.mktemp("dbt")
    path = tmp / "warehouse.duckdb"
    conn = db.connect(str(path))
    _seed_raw(conn)
    conn.close()

    assert core.transform(path, PROJECT, tmp / "dbt")

    conn = duckdb.connect(str(path))  # same config as dbt's in-process connection
    yield conn
    conn.close()


def test_weather_converted_to_local_hours(built: duckdb.DuckDBPyConnection) -> None:
    rows = built.execute(
        "SELECT hour_local, temperature_c FROM staging.stg_weather_hourly "
        "WHERE hour_local BETWEEN '2024-01-01' AND '2024-01-01 02:00' ORDER BY 1"
    ).fetchall()

    assert rows == [
        (datetime(2024, 1, 1, 0), 1.0),
        (datetime(2024, 1, 1, 1), 2.0),
        (datetime(2024, 1, 1, 2), 3.0),
    ]


def test_fall_back_hour_merges_two_utc_hours(built: duckdb.DuckDBPyConnection) -> None:
    row = built.execute(
        "SELECT temperature_c, precipitation_mm, weather_code, utc_hours "
        "FROM staging.stg_weather_hourly WHERE hour_local = '2024-11-03 01:00'"
    ).fetchone()

    assert row == (15.0, 3.0, 63, 2)  # avg temp, summed precip, worst code


def test_mart_one_row_per_weather_hour_with_ride_stats(
    built: duckdb.DuckDBPyConnection,
) -> None:
    rows = built.execute(
        "SELECT hour_local, rides, avg_fare, tip_pct_card, avg_duration_min, temperature_c "
        "FROM marts.rides_weather_hourly WHERE hour_local < '2024-01-01 03:00' ORDER BY 1"
    ).fetchall()

    assert rows == [
        (datetime(2024, 1, 1, 0), 2, 15.0, 0.2, 20.0, 1.0),
        (datetime(2024, 1, 1, 1), 1, 15.0, None, 15.0, 2.0),  # cash only: no tip %
        (datetime(2024, 1, 1, 2), 0, None, None, None, 3.0),  # no rides, still a row
    ]


def test_mart_speed_is_distance_over_time(built: duckdb.DuckDBPyConnection) -> None:
    row = built.execute(
        "SELECT avg_speed_mph FROM marts.rides_weather_hourly WHERE hour_local = '2024-01-01 00:00'"
    ).fetchone()

    assert row is not None
    assert row[0] == pytest.approx(6 / (40 / 60))  # 6 miles over 40 minutes total


def test_trips_outside_weather_coverage_not_in_mart(built: duckdb.DuckDBPyConnection) -> None:
    assert built.execute(
        "SELECT count(*) FROM marts.rides_weather_hourly WHERE hour_local < '2024-01-01'"
    ).fetchone() == (0,)


def test_mart_skips_months_without_trips(built: duckdb.DuckDBPyConnection) -> None:
    """Weather arrives ~2 months before TLC: those hours must not show up as 0 rides."""
    months = built.execute(
        "SELECT DISTINCT strftime(hour_local, '%Y-%m') FROM marts.rides_weather_hourly"
    ).fetchall()

    assert months == [("2024-01",)]  # not 2023-12 (UTC edge) nor 2024-11 (no trips)


def test_build_fails_when_a_trip_month_misses_weather_hours(tmp_path: Path) -> None:
    """E.g. M+1 weather not published yet: M's last local hours (in M+1's UTC file) are gone."""
    path = tmp_path / "warehouse.duckdb"
    conn = db.connect(str(path))
    _seed_raw(conn)
    conn.execute("DELETE FROM raw.weather_hourly WHERE observed_at_utc >= '2024-02-01'")
    conn.close()

    assert not core.transform(path, PROJECT, tmp_path / "dbt")
