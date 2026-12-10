from pathlib import Path

import pytest

from tlc_weather.contracts import ColumnSpec, Contract, check_schema, load_contract

CONTRACT = Contract(
    feed="yellow",
    columns={
        "pickup_at": ColumnSpec("timestamp", required=True, aliases=("tpep_pickup_datetime",)),
        "fare_amount": ColumnSpec("float", required=True),
        "passenger_count": ColumnSpec("number", required=False),
        "airport_fee": ColumnSpec("float", required=False),
    },
)

GOOD = {
    "tpep_pickup_datetime": "TIMESTAMP",
    "fare_amount": "DOUBLE",
    "passenger_count": "BIGINT",
    "Airport_fee": "DOUBLE",
}


def test_load_contract_from_yaml(tmp_path: Path) -> None:
    p = tmp_path / "yellow.yaml"
    p.write_text(
        "feed: yellow\n"
        "columns:\n"
        "  pickup_at: {type: timestamp, required: true, aliases: [tpep_pickup_datetime]}\n"
        "  fare_amount: {type: float, required: true}\n"
        "  passenger_count: {type: number}\n"
        "  airport_fee: {type: float}\n"
    )

    assert load_contract(p) == CONTRACT


def test_unknown_type_in_yaml_rejected(tmp_path: Path) -> None:
    p = tmp_path / "bad.yaml"
    p.write_text("feed: yellow\ncolumns:\n  x: {type: money}\n")

    with pytest.raises(ValueError, match="x: unknown type 'money'"):
        load_contract(p)


def test_aliases_and_case_drift_map_to_canonical_names() -> None:
    result = check_schema(CONTRACT, GOOD)

    assert result.ok
    assert result.mapping == {
        "pickup_at": "tpep_pickup_datetime",
        "fare_amount": "fare_amount",
        "passenger_count": "passenger_count",
        "airport_fee": "Airport_fee",
    }


def test_optional_column_absent_is_fine() -> None:
    actual = {k: v for k, v in GOOD.items() if k != "Airport_fee"}

    result = check_schema(CONTRACT, actual)

    assert result.ok
    assert "airport_fee" not in result.mapping


def test_unknown_column_is_warning_not_error() -> None:
    result = check_schema(CONTRACT, {**GOOD, "cbd_congestion_fee": "DOUBLE"})

    assert result.ok
    assert result.unknown == ["cbd_congestion_fee"]


def test_missing_required_column_fails() -> None:
    actual = {k: v for k, v in GOOD.items() if k != "fare_amount"}

    result = check_schema(CONTRACT, actual)

    assert not result.ok
    assert result.errors == ["missing required column: fare_amount"]


@pytest.mark.parametrize(
    ("col", "duck_type", "ok"),
    [
        ("passenger_count", "DOUBLE", True),  # number accepts float
        ("passenger_count", "INTEGER", True),  # number accepts int
        ("fare_amount", "DECIMAL(10,2)", True),
        ("fare_amount", "VARCHAR", False),
        # tz-aware would be cast to naive using the session TimeZone: machine-dependent
        ("tpep_pickup_datetime", "TIMESTAMP WITH TIME ZONE", False),
        ("tpep_pickup_datetime", "TIMESTAMP_NS", True),
        ("tpep_pickup_datetime", "VARCHAR", False),
    ],
)
def test_type_families(col: str, duck_type: str, ok: bool) -> None:
    result = check_schema(CONTRACT, {**GOOD, col: duck_type})

    assert result.ok is ok


def test_wrong_type_error_names_column_and_types() -> None:
    result = check_schema(CONTRACT, {**GOOD, "fare_amount": "VARCHAR"})

    assert result.errors == ["fare_amount: expected float, got VARCHAR"]


# Schema of the real green_tripdata_2024-01.parquet footer (lpep_* names, ehail_fee, trip_type).
GREEN_2024_01 = {
    "VendorID": "INTEGER",
    "lpep_pickup_datetime": "TIMESTAMP",
    "lpep_dropoff_datetime": "TIMESTAMP",
    "store_and_fwd_flag": "VARCHAR",
    "RatecodeID": "BIGINT",
    "PULocationID": "INTEGER",
    "DOLocationID": "INTEGER",
    "passenger_count": "BIGINT",
    "trip_distance": "DOUBLE",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "ehail_fee": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "payment_type": "BIGINT",
    "trip_type": "BIGINT",
    "congestion_surcharge": "DOUBLE",
}


def test_green_contract_matches_real_green_file() -> None:
    green = load_contract(Path(__file__).resolve().parents[1] / "contracts" / "green.yaml")

    result = check_schema(green, GREEN_2024_01)

    assert (result.errors, result.unknown) == ([], [])
    assert result.mapping["pickup_at"] == "lpep_pickup_datetime"


def test_all_null_optional_column_is_accepted() -> None:
    """Green 2020-04..2022-06 store an empty ehail_fee; DuckDB types it "NULL"."""
    result = check_schema(CONTRACT, {**GOOD, "Airport_fee": '"NULL"'})

    assert result.errors == []


def test_all_null_required_column_fails() -> None:
    result = check_schema(CONTRACT, {**GOOD, "fare_amount": '"NULL"'})

    assert result.errors == ['fare_amount: expected float, got "NULL"']
