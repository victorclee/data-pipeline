from pathlib import Path

import pytest
from conftest import Warehouse
from structlog.testing import capture_logs

from tlc_weather.contracts import ColumnSpec, Contract, check_schema, load_contract
from tlc_weather.ledger import Status
from tlc_weather.sources import raw_path
from tlc_weather.tlc_source import tlc_filename
from tlc_weather.validate import validate_month

REPO = Path(__file__).resolve().parents[1]
MONTH = "2024-01"
CONTRACT = Contract(
    feed="yellow",
    columns={
        "pickup_at": ColumnSpec("timestamp", required=True, aliases=("tpep_pickup_datetime",)),
        "fare_amount": ColumnSpec("float", required=True),
    },
)
GOOD_SELECT = "SELECT TIMESTAMP '2024-01-01 00:10' AS tpep_pickup_datetime, 12.5 AS fare_amount"

# Real yellow_tripdata_2024-01.parquet schema as DuckDB describes it.
YELLOW_2024_01 = {
    "VendorID": "INTEGER",
    "tpep_pickup_datetime": "TIMESTAMP",
    "tpep_dropoff_datetime": "TIMESTAMP",
    "passenger_count": "BIGINT",
    "trip_distance": "DOUBLE",
    "RatecodeID": "BIGINT",
    "store_and_fwd_flag": "VARCHAR",
    "PULocationID": "INTEGER",
    "DOLocationID": "INTEGER",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "Airport_fee": "DOUBLE",
}


def test_repo_yellow_contract_accepts_real_2024_01_schema() -> None:
    contract = load_contract(REPO / "contracts" / "yellow.yaml")

    result = check_schema(contract, YELLOW_2024_01)

    assert result.errors == []
    assert result.unknown == []


class Env(Warehouse):
    @property
    def dest(self) -> Path:
        return Path(raw_path(str(self.raw_root), "yellow", MONTH, tlc_filename("yellow", MONTH)))

    def downloaded(self, select: str | None = GOOD_SELECT, raw: bytes | None = None) -> None:
        self.dest.parent.mkdir(parents=True, exist_ok=True)
        if raw is not None:
            self.dest.write_bytes(raw)
        else:
            self.conn.execute(f"COPY ({select}) TO '{self.dest}' (FORMAT parquet)")
        self.at_status("yellow", MONTH, Status.DOWNLOADED)

    def run(self, run_id: str = "r1") -> Status | None:
        return validate_month(
            self.conn, CONTRACT, self.ledger, self.metrics, str(self.raw_root), MONTH, run_id
        )


@pytest.fixture
def env(wh: Warehouse) -> Env:
    return Env(wh.conn, wh.ledger, wh.metrics, wh.raw_root)


def test_conforming_file_is_validated(env: Env) -> None:
    env.downloaded()

    assert env.run() is Status.VALIDATED
    assert env.entry("yellow", MONTH).status is Status.VALIDATED
    [m] = env.metrics.for_run("r1")
    assert (m.stage, m.status) == ("validate", "validated")


def test_unknown_column_warns_but_validates(env: Env) -> None:
    env.downloaded(f"SELECT *, 1.0 AS cbd_congestion_fee FROM ({GOOD_SELECT})")

    with capture_logs() as logs:
        assert env.run() is Status.VALIDATED

    [warn] = [e for e in logs if e["log_level"] == "warning"]
    assert warn["event"] == "schema_drift"
    assert warn["columns"] == ["cbd_congestion_fee"]
    assert (warn["feed"], warn["month"]) == ("yellow", MONTH)
    entry = env.entry("yellow", MONTH)
    assert entry.note == "schema_drift: cbd_congestion_fee"


def test_missing_required_column_fails_with_reason(env: Env) -> None:
    env.downloaded("SELECT TIMESTAMP '2024-01-01' AS tpep_pickup_datetime")

    assert env.run() is Status.FAILED

    entry = env.entry("yellow", MONTH)
    assert entry.status is Status.FAILED
    assert entry.error == "missing required column: fare_amount"
    [m] = env.metrics.for_run("r1")
    assert m.status == "failed"


def test_unreadable_file_fails(env: Env) -> None:
    env.downloaded(raw=b"not a parquet file")

    assert env.run() is Status.FAILED
    entry = env.entry("yellow", MONTH)
    assert entry.error is not None
    assert entry.error.startswith("unreadable parquet:")


def test_month_not_downloaded_is_skipped(env: Env) -> None:
    assert env.run() is None
    [m] = env.metrics.for_run("r1")
    assert m.status == "skipped"


def test_already_validated_month_is_left_alone(env: Env) -> None:
    env.downloaded()
    env.run("r1")

    assert env.run("r2") is Status.VALIDATED

    entry = env.entry("yellow", MONTH)
    assert entry.run_id == "r1"
    [m] = env.metrics.for_run("r2")
    assert m.status == "skipped"
