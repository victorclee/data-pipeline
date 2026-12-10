import json
from pathlib import Path

import pytest
from conftest import Warehouse

from tlc_weather.contracts import Contract, load_contract
from tlc_weather.ledger import Status
from tlc_weather.load import TYPE_SQL, load_month
from tlc_weather.sources import raw_path
from tlc_weather.tlc_source import tlc_filename

REPO = Path(__file__).resolve().parents[1]
YELLOW = load_contract(REPO / "contracts" / "yellow.yaml")
MONTH = "2024-01"


def trips(n: int, fare: float = 10.0, extra_cols: str = "") -> str:
    """Tiny yellow file: required cols + VendorID + Airport_fee, n rows."""
    return f"""
        SELECT 1::INTEGER AS VendorID,
               TIMESTAMP '2024-01-01 00:00' + to_minutes(range) AS tpep_pickup_datetime,
               TIMESTAMP '2024-01-01 00:15' + to_minutes(range) AS tpep_dropoff_datetime,
               2.5 AS trip_distance,
               132::INTEGER AS PULocationID,
               236::INTEGER AS DOLocationID,
               ({fare} + range)::DOUBLE AS fare_amount,
               ({fare} + range + 3)::DOUBLE AS total_amount,
               1.75::DOUBLE AS Airport_fee
               {extra_cols}
        FROM range({n})
    """


class Env(Warehouse):
    def validated(self, select: str, run_id: str = "r1") -> None:
        """Put a file on disk and move its ledger entry to validated."""
        dest = Path(raw_path(str(self.raw_root), "yellow", MONTH, tlc_filename("yellow", MONTH)))
        dest.parent.mkdir(parents=True, exist_ok=True)
        self.conn.execute(f"COPY ({select}) TO '{dest}' (FORMAT parquet)")
        self.at_status("yellow", MONTH, Status.VALIDATED, run_id)

    def run(self, run_id: str = "r1", contract: Contract = YELLOW) -> Status | None:
        return load_month(
            self.conn, contract, self.ledger, self.metrics, str(self.raw_root), MONTH, run_id
        )


@pytest.fixture
def env(wh: Warehouse) -> Env:
    return Env(wh.conn, wh.ledger, wh.metrics, wh.raw_root)


@pytest.mark.parametrize("feed", ["yellow", "green"])
def test_raw_table_matches_contract(env: Env, feed: str) -> None:
    contract = load_contract(REPO / "contracts" / f"{feed}.yaml")
    rows = env.rows(
        "SELECT column_name, data_type FROM duckdb_columns() "
        f"WHERE schema_name = 'raw' AND table_name = '{feed}_trips'"
    )
    cols = {str(name): str(dtype) for name, dtype in rows}
    assert cols, f"raw.{feed}_trips missing"
    for name, spec in contract.columns.items():
        assert cols[name] == TYPE_SQL[spec.type], name
    assert {"month", "_extra", "_run_id", "_loaded_at", "_source_file"} <= cols.keys()


def test_validated_month_is_loaded_with_canonical_names(env: Env) -> None:
    env.validated(trips(3))

    assert env.run() is Status.LOADED

    assert env.rows(
        "SELECT pu_location_id, do_location_id, fare_amount, airport_fee, month, _run_id "
        "FROM raw.yellow_trips ORDER BY fare_amount"
    ) == [
        (132, 236, 10.0, 1.75, MONTH, "r1"),
        (132, 236, 11.0, 1.75, MONTH, "r1"),
        (132, 236, 12.0, 1.75, MONTH, "r1"),
    ]
    entry = env.entry("yellow", MONTH)
    assert (entry.status, entry.row_count) == (Status.LOADED, 3)


def test_reload_replaces_month_without_duplicates(env: Env) -> None:
    env.validated(trips(3, fare=10.0))
    env.run("r1")
    env.validated(trips(2, fare=50.0), run_id="r2")

    assert env.run("r2") is Status.LOADED

    assert env.rows("SELECT fare_amount, _run_id FROM raw.yellow_trips ORDER BY 1") == [
        (50.0, "r2"),
        (51.0, "r2"),
    ]


def test_failed_insert_keeps_previous_rows(env: Env) -> None:
    env.validated(trips(3))
    env.run("r1")
    # UBIGINT max passes the `int` family check but overflows the BIGINT cast mid-INSERT,
    # i.e. after the month's DELETE already ran inside the transaction.
    # (Not HUGEINT: parquet stores that as DOUBLE, which check_schema rejects early.)
    huge = "18446744073709551615::UBIGINT AS PULocationID"
    bad = trips(2).replace("132::INTEGER AS PULocationID", huge)
    env.validated(bad, run_id="r2")

    assert env.run("r2") is Status.FAILED

    assert env.rows("SELECT count(*), any_value(_run_id) FROM raw.yellow_trips") == [(3, "r1")]
    entry = env.entry("yellow", MONTH)
    assert entry.status is Status.FAILED
    assert entry.error is not None and entry.error.startswith("load failed:")


def test_schema_mismatch_fails_before_touching_rows(env: Env) -> None:
    env.validated(trips(3))
    env.run("r1")
    env.validated(trips(1).replace("132::INTEGER AS PULocationID", "'x' AS PULocationID"), "r2")

    assert env.run("r2") is Status.FAILED

    assert env.rows("SELECT count(*) FROM raw.yellow_trips") == [(3,)]
    entry = env.entry("yellow", MONTH)
    assert entry.error is not None
    assert "pu_location_id: expected int, got VARCHAR" in entry.error


def test_optional_column_absent_loads_null(env: Env) -> None:
    env.validated(trips(1))

    env.run()

    assert env.rows("SELECT passenger_count, congestion_surcharge FROM raw.yellow_trips") == [
        (None, None)
    ]


def test_all_null_optional_column_loads_null(env: Env) -> None:
    env.validated(trips(1, extra_cols=", NULL AS congestion_surcharge"))

    assert env.run() is Status.LOADED
    assert env.rows("SELECT congestion_surcharge FROM raw.yellow_trips") == [(None,)]


def test_congestion_fee_is_a_column_not_extra(env: Env) -> None:
    env.validated(trips(1, extra_cols=", 0.75::DOUBLE AS cbd_congestion_fee"))

    env.run()

    assert env.rows("SELECT cbd_congestion_fee, _extra FROM raw.yellow_trips") == [(0.75, None)]


def test_unknown_columns_go_to_extra_json(env: Env) -> None:
    env.validated(trips(1, extra_cols=", 'app'::VARCHAR AS request_source"))

    env.run()

    [(extra,)] = env.rows("SELECT _extra FROM raw.yellow_trips")
    assert json.loads(str(extra)) == {"request_source": "app"}


def test_no_unknown_columns_means_null_extra(env: Env) -> None:
    env.validated(trips(1))

    env.run()

    assert env.rows("SELECT _extra FROM raw.yellow_trips") == [(None,)]


def test_month_not_validated_is_skipped(env: Env) -> None:
    assert env.run() is None
    [m] = env.metrics_for("r1")
    assert (m.stage, m.status) == ("load", "skipped")


def test_metric_counts_rows_in_and_out(env: Env) -> None:
    env.validated(trips(4))

    env.run()

    [m] = env.metrics_for("r1")
    assert (m.stage, m.status, m.rows_in, m.rows_out) == ("load", "loaded", 4, 4)


def test_rows_record_source_file(env: Env) -> None:
    env.validated(trips(2))

    env.run()

    path = raw_path(str(env.raw_root), "yellow", MONTH, tlc_filename("yellow", MONTH))
    assert env.rows("SELECT DISTINCT _source_file FROM raw.yellow_trips") == [(path,)]


def test_unexpected_error_rolls_back_and_frees_connection(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bug mid-transaction must not leave it open, or every later month in the run fails."""
    env.validated(trips(3))
    env.run("r1")
    env.validated(trips(2), run_id="r2")

    def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("bug")

    monkeypatch.setattr(env.ledger, "advance", boom)
    with pytest.raises(RuntimeError, match="bug"):
        env.run("r2")

    env.conn.begin()  # would raise TransactionException if the txn leaked
    env.conn.rollback()
    assert env.rows("SELECT count(*), any_value(_run_id) FROM raw.yellow_trips") == [(3, "r1")]
