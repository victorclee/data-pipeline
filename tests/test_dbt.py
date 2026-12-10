"""dbt build against a tiny migrated warehouse: staging + mart + dbt tests, no network."""

import json
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path

import duckdb
import pytest
import yaml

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
    # Trips in naive NYC local time (as TLC publishes them). passenger_count NULL: flagged
    # no_passengers, which is reported but does not make a trip invalid.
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
    # One row per rule on Jan 20 12:00, vendor_id = row marker (see RULE_ROWS).
    conn.execute(
        """
        INSERT INTO raw.yellow_trips
            (vendor_id, pickup_at, dropoff_at, passenger_count, pu_location_id, do_location_id,
             trip_distance, fare_amount, total_amount, payment_type, month, _run_id)
        VALUES
          (1, '2024-01-20 12:00', '2024-01-20 12:10', 1, 1, 2, 1.0, -5.0, -5.0, 2, '2024-01', 'r'),
          (2, '2024-01-20 12:00', '2024-01-20 12:10', 1, 1, 2, 0.0, 5.0, 5.0, 2, '2024-01', 'r'),
          (3, '2024-01-20 12:00', '2024-01-20 11:50', 1, 1, 2, 1.0, 5.0, 5.0, 2, '2024-01', 'r'),
          (4, '2024-01-20 12:00', '2024-01-20 22:01', 1, 1, 2, 1.0, 5.0, 5.0, 2, '2024-01', 'r'),
          (5, '2024-01-20 12:00', '2024-01-20 12:10', 1, 1, 2, 1.0, NULL, 5.0, 2, '2024-01', 'r'),
          (6, '2024-01-20 12:00', '2024-01-20 12:10', 0, 1, 2, 1.0, 5.0, 5.0, 2, '2024-01', 'r')
        """
    )
    # Reversal pair (vendor 7): a card fare, then the same trip with every amount negated.
    # One ride; neither row's fare counts (the charge was refunded).
    conn.execute(
        """
        INSERT INTO raw.yellow_trips
            (vendor_id, pickup_at, dropoff_at, passenger_count, pu_location_id, do_location_id,
             trip_distance, fare_amount, tip_amount, total_amount, payment_type, month, _run_id)
        VALUES
          (7, '2024-01-01 01:30', '2024-01-01 01:40', 1, 1, 2, 1.0, 30.0, 6.0, 36.0, 1,
           '2024-01', 'r'),
          (7, '2024-01-01 01:30', '2024-01-01 01:40', 1, 1, 2, 1.0, -30.0, -6.0, -36.0, 1,
           '2024-01', 'r')
        """
    )
    # Vendor 8: a pair at 12:00, then +7 at 12:01 and -7 at 12:02, which pair with nothing.
    conn.execute(
        """
        INSERT INTO raw.yellow_trips
            (vendor_id, pickup_at, dropoff_at, passenger_count, pu_location_id, do_location_id,
             trip_distance, fare_amount, total_amount, payment_type, month, _run_id)
        VALUES
          (8, '2024-01-20 12:00', '2024-01-20 12:10', 1, 1, 2, 1.0, 7.0, 7.0, 2, '2024-01', 'r'),
          (8, '2024-01-20 12:00', '2024-01-20 12:10', 1, 1, 2, 1.0, -7.0, -7.0, 2, '2024-01', 'r'),
          (8, '2024-01-20 12:01', '2024-01-20 12:10', 1, 1, 2, 1.0, 7.0, 7.0, 2, '2024-01', 'r'),
          (8, '2024-01-20 12:02', '2024-01-20 12:10', 1, 1, 2, 1.0, -7.0, -7.0, 2, '2024-01', 'r')
        """
    )
    _valid_trips(conn, "yellow", 400)
    # Green: one valid card trip in local hour 1, one negative fare with no twin (a ride, but
    # its fare is left out of fare stats).
    conn.execute(
        """
        INSERT INTO raw.green_trips
            (pickup_at, dropoff_at, passenger_count, pu_location_id, do_location_id,
             trip_distance, fare_amount, tip_amount, total_amount, payment_type, month, _run_id)
        VALUES
          ('2024-01-01 01:30', '2024-01-01 01:40', 1, 1, 2, 1.0, 5.0, 1.0, 6.0, 1, '2024-01', 'r'),
          ('2024-01-01 00:30', '2024-01-01 00:40', 1, 1, 2, 1.0, -9.0, 0.0, -9.0, 2, '2024-01', 'r')
        """
    )
    _valid_trips(conn, "green", 100)


def _valid_trips(conn: duckdb.DuckDBPyConnection, feed: str, n: int) -> None:
    """n valid trips on Jan 10, one per minute from 12:00 (pads the invalid share)."""
    conn.execute(
        f"""
        INSERT INTO raw.{feed}_trips
            (pickup_at, dropoff_at, passenger_count, pu_location_id, do_location_id,
             trip_distance, fare_amount, total_amount, payment_type, month, _run_id)
        SELECT TIMESTAMP '2024-01-10 12:00' + to_minutes(i), TIMESTAMP '2024-01-10 12:10'
            + to_minutes(i), 1, 1, 2, 1.0, 5.0, 5.0, 2, '2024-01', 'r'
        FROM range({n}) t(i)
        """
    )


def _invalid_green(n: int) -> str:
    """SQL adding n zero-distance green trips in January."""
    return f"""
        INSERT INTO raw.green_trips
            (pickup_at, dropoff_at, passenger_count, pu_location_id, do_location_id,
             trip_distance, fare_amount, total_amount, month, _run_id)
        SELECT TIMESTAMP '2024-01-11 12:00', TIMESTAMP '2024-01-11 12:10', 1, 1, 2, 0.0,
            5.0, 5.0, '2024-01', 'r'
        FROM range({n})
    """


def _build(tmp: Path, change: str = "") -> tuple[bool, dict[str, str]]:
    """Seed + optional extra SQL, dbt build. Returns (success, test name -> status)."""
    path = tmp / "warehouse.duckdb"
    conn = db.connect(str(path))
    _seed_raw(conn)
    if change:
        conn.execute(change)
    conn.close()
    ok = core.transform(path, PROJECT, tmp / "dbt")
    results = json.loads((tmp / "dbt" / "target" / "run_results.json").read_text())["results"]
    return ok, {r["unique_id"].split(".")[2]: r["status"] for r in results}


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
        # green -9 fare: a ride, but not in avg_fare
        (datetime(2024, 1, 1, 0), 3, 15.0, 0.2, pytest.approx(50 / 3), 1.0),
        # yellow cash + green card + reversal twin (a ride, fare left out of fare stats)
        (datetime(2024, 1, 1, 1), 3, 10.0, 0.2, pytest.approx(35 / 3), 2.0),
        (datetime(2024, 1, 1, 2), 0, None, None, None, 3.0),  # no rides, still a row
    ]


def test_mart_speed_is_distance_over_time(built: duckdb.DuckDBPyConnection) -> None:
    row = built.execute(
        "SELECT avg_speed_mph FROM marts.rides_weather_hourly WHERE hour_local = '2024-01-01 00:00'"
    ).fetchone()

    assert row is not None
    assert row[0] == pytest.approx(7 / (50 / 60))  # 7 miles over 50 minutes total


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
    ok, _ = _build(tmp_path, "DELETE FROM raw.weather_hourly WHERE observed_at_utc >= '2024-02-01'")

    assert not ok


def test_trips_union_every_feed(built: duckdb.DuckDBPyConnection) -> None:
    rows = built.execute(
        "SELECT feed, count(*) FROM staging.stg_trips GROUP BY feed ORDER BY feed"
    ).fetchall()

    assert rows == [("green", 102), ("yellow", 416)]


RULES = [
    "reversal",
    "negative_fare",
    "zero_distance",
    "dropoff_before_pickup",
    "outside_file_month",
    "over_10h",
    "no_passengers",
]
# vendor_id marker -> the one rule its row breaks (see _seed_raw)
RULE_ROWS = {
    1: "negative_fare",
    2: "zero_distance",
    3: "dropoff_before_pickup",
    4: "over_10h",
    5: "negative_fare",  # NULL fare: a NULL in a rule's column counts as flagged
    6: "no_passengers",
}
REPORT_ONLY = {"negative_fare", "no_passengers"}  # flagged, but the trip stays is_valid


@pytest.mark.parametrize(("vendor", "rule"), RULE_ROWS.items())
def test_each_rule_flags_only_its_row(
    built: duckdb.DuckDBPyConnection, vendor: int, rule: str
) -> None:
    row = built.execute(
        f"SELECT {', '.join(RULES)}, is_valid, is_fare_valid FROM staging.stg_trips "
        "WHERE feed = 'yellow' AND vendor_id = ?",
        [vendor],
    ).fetchone()

    assert row is not None
    flagged = {r for r, on in zip(RULES, row[:-2], strict=True) if on}
    assert flagged == {rule}
    assert row[-2] is (rule in REPORT_ONLY)
    assert row[-1] is (rule != "negative_fare")  # a bad fare stays out of fare stats


def test_reversal_pair_is_one_ride_without_fare(built: duckdb.DuckDBPyConnection) -> None:
    rows = built.execute(
        "SELECT fare_amount, reversal, negative_fare, is_valid, is_fare_valid "
        "FROM staging.stg_trips WHERE feed = 'yellow' AND vendor_id = 7 ORDER BY fare_amount"
    ).fetchall()

    assert rows == [
        (-30.0, True, False, False, False),  # the reversal: not a trip
        (30.0, False, False, True, False),  # the refunded trip: a ride, fare left out
    ]


def test_reversal_needs_the_same_trip(built: duckdb.DuckDBPyConnection) -> None:
    rows = built.execute(
        "SELECT pickup_at.minute(), fare_amount, reversal, is_fare_valid FROM staging.stg_trips "
        "WHERE feed = 'yellow' AND vendor_id = 8 ORDER BY 1, 2"
    ).fetchall()

    assert rows == [
        (0, -7.0, True, False),
        (0, 7.0, False, False),
        (1, 7.0, False, True),  # a later pickup is another trip
        (2, -7.0, False, False),  # bad fare, no twin: negative_fare, not a reversal
    ]


def test_pickup_outside_file_month_flagged(built: duckdb.DuckDBPyConnection) -> None:
    assert built.execute(
        "SELECT outside_file_month, is_valid FROM staging.stg_trips WHERE pickup_at < '2024-01-01'"
    ).fetchall() == [(True, False)]


def test_flags_are_never_null(built: duckdb.DuckDBPyConnection) -> None:
    nulls = " OR ".join(f"{r} IS NULL" for r in [*RULES, "is_valid", "is_fare_valid"])
    assert built.execute(f"SELECT count(*) FROM staging.stg_trips WHERE {nulls}").fetchone() == (0,)


def test_dq_summary_counts_per_feed_month(built: duckdb.DuckDBPyConnection) -> None:
    rows = built.execute(
        "SELECT feed, month, rows, invalid_rows, invalid_pct, reversal_rows, negative_fare_rows, "
        "outside_file_month_rows, no_passengers_rows FROM marts.dq_summary ORDER BY feed"
    ).fetchall()

    assert rows == [
        ("green", "2024-01", 102, 0, 0.0, 0, 1, 0, 0),
        # invalid: rule rows 2-4, the 2002 pickup, 2 reversals; no_passengers: 4 NULL + vendor 6
        ("yellow", "2024-01", 416, 6, pytest.approx(6 / 416), 2, 3, 1, 5),
    ]


def test_invalid_share_over_2_pct_warns(tmp_path: Path) -> None:
    ok, tests = _build(tmp_path, _invalid_green(5))  # 5 / 107 = 4.7%

    assert ok
    assert tests["invalid_pct_warn"] == "warn"
    assert tests["invalid_pct_error"] == "pass"


def test_invalid_share_over_10_pct_fails_build(tmp_path: Path) -> None:
    ok, tests = _build(tmp_path, _invalid_green(25))  # 25 / 127 = 20%

    assert not ok
    assert tests["invalid_pct_error"] == "fail"


def test_month_missing_a_feed_warns(tmp_path: Path) -> None:
    """Citywide totals would silently drop a feed whose load failed for that month."""
    ok, tests = _build(tmp_path, "DELETE FROM raw.green_trips")

    assert ok
    assert tests["assert_trip_months_have_every_feed"] == "warn"


def test_dbt_feed_list_matches_pipeline() -> None:
    """The union in stg_trips and the ingest loop must cover the same feeds."""
    project = yaml.safe_load((PROJECT / "dbt_project.yml").read_text())

    assert project["vars"]["tlc_feeds"] == list(core.TLC_FEEDS)
