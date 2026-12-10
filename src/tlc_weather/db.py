"""Warehouse connection + versioned schema migrations.

MIGRATIONS is append-only: never edit a released step, add a new one. Version N is
MIGRATIONS[N-1]. Each step runs in its own transaction with its version row, so a
failed step leaves the DB at the previous version.
"""

import duckdb

MIGRATIONS: list[str] = [
    # 1: ledger + stage metrics
    """
    CREATE SCHEMA IF NOT EXISTS ops;
    CREATE TABLE ops.ledger (
        feed VARCHAR NOT NULL,
        month VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        source_url VARCHAR NOT NULL,
        etag VARCHAR,
        run_id VARCHAR NOT NULL,
        sha256 VARCHAR,
        row_count BIGINT,
        error VARCHAR,
        note VARCHAR,
        attempts INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (feed, month)
    );
    CREATE SEQUENCE ops.stage_metrics_seq;
    CREATE TABLE ops.stage_metrics (
        id BIGINT PRIMARY KEY DEFAULT nextval('ops.stage_metrics_seq'),
        run_id VARCHAR NOT NULL,
        stage VARCHAR NOT NULL,
        feed VARCHAR NOT NULL,
        month VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        rows_in BIGINT,
        rows_out BIGINT,
        size_bytes BIGINT,
        duration_ms BIGINT NOT NULL,
        recorded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
    );
    """,
    # 2: raw yellow trips (columns mirror contracts/yellow.yaml, types per load.TYPE_SQL)
    """
    CREATE SCHEMA IF NOT EXISTS raw;
    CREATE TABLE raw.yellow_trips (
        vendor_id BIGINT,
        pickup_at TIMESTAMP,
        dropoff_at TIMESTAMP,
        passenger_count DOUBLE,
        trip_distance DOUBLE,
        ratecode_id DOUBLE,
        store_and_fwd_flag VARCHAR,
        pu_location_id BIGINT,
        do_location_id BIGINT,
        payment_type DOUBLE,
        fare_amount DOUBLE,
        extra DOUBLE,
        mta_tax DOUBLE,
        tip_amount DOUBLE,
        tolls_amount DOUBLE,
        improvement_surcharge DOUBLE,
        total_amount DOUBLE,
        congestion_surcharge DOUBLE,
        airport_fee DOUBLE,
        month VARCHAR NOT NULL,
        _extra JSON,
        _run_id VARCHAR NOT NULL,
        _loaded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
    );
    """,
    # 3: lineage column on yellow; raw hourly weather (UTC, one row per hour)
    """
    ALTER TABLE raw.yellow_trips ADD COLUMN _source_file VARCHAR;
    CREATE TABLE raw.weather_hourly (
        observed_at_utc TIMESTAMP NOT NULL,
        temperature_2m DOUBLE,
        precipitation DOUBLE,
        rain DOUBLE,
        snowfall DOUBLE,
        wind_speed_10m DOUBLE,
        weather_code INTEGER,
        grid_latitude DOUBLE,
        grid_longitude DOUBLE,
        month VARCHAR NOT NULL,
        _source_file VARCHAR,
        _run_id VARCHAR NOT NULL,
        _loaded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
    );
    """,
    # 4: one row per pipeline invocation
    """
    CREATE TABLE ops.runs (
        run_id VARCHAR PRIMARY KEY,
        command VARCHAR NOT NULL,
        status VARCHAR NOT NULL,
        git_sha VARCHAR,
        error VARCHAR,
        started_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
        finished_at TIMESTAMPTZ
    );
    """,
    # 5: raw green trips (columns mirror contracts/green.yaml, types per load.TYPE_SQL)
    """
    CREATE TABLE raw.green_trips (
        vendor_id BIGINT,
        pickup_at TIMESTAMP,
        dropoff_at TIMESTAMP,
        passenger_count DOUBLE,
        trip_distance DOUBLE,
        ratecode_id DOUBLE,
        store_and_fwd_flag VARCHAR,
        pu_location_id BIGINT,
        do_location_id BIGINT,
        payment_type DOUBLE,
        fare_amount DOUBLE,
        extra DOUBLE,
        mta_tax DOUBLE,
        tip_amount DOUBLE,
        tolls_amount DOUBLE,
        ehail_fee DOUBLE,
        improvement_surcharge DOUBLE,
        total_amount DOUBLE,
        trip_type DOUBLE,
        congestion_surcharge DOUBLE,
        month VARCHAR NOT NULL,
        _extra JSON,
        _run_id VARCHAR NOT NULL,
        _loaded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
        _source_file VARCHAR
    );
    """,
    # 6: yellow congestion pricing fee (Manhattan CBD, from 2025-01; NULL before)
    """
    ALTER TABLE raw.yellow_trips ADD COLUMN cbd_congestion_fee DOUBLE;
    """,
    # 7: same fee on green
    """
    ALTER TABLE raw.green_trips ADD COLUMN cbd_congestion_fee DOUBLE;
    """,
    # 8: months loaded before 6/7 kept the fee in _extra and the ledger never reloads them,
    # so move it into the column (merge-patch with null drops the key; empty _extra -> NULL)
    """
    UPDATE raw.yellow_trips
    SET cbd_congestion_fee = CAST(_extra ->> 'cbd_congestion_fee' AS DOUBLE),
        _extra = nullif(json_merge_patch(_extra, '{"cbd_congestion_fee": null}'), '{}')
    WHERE json_exists(_extra, '$.cbd_congestion_fee');
    UPDATE raw.green_trips
    SET cbd_congestion_fee = CAST(_extra ->> 'cbd_congestion_fee' AS DOUBLE),
        _extra = nullif(json_merge_patch(_extra, '{"cbd_congestion_fee": null}'), '{}')
    WHERE json_exists(_extra, '$.cbd_congestion_fee');
    """,
]

_BOOKKEEPING = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
);
"""


def connect(path: str) -> duckdb.DuckDBPyConnection:
    """Open the warehouse and bring its schema up to date."""
    conn = duckdb.connect(path)
    migrate(conn)
    return conn


def schema_version(conn: duckdb.DuckDBPyConnection) -> int:
    row = conn.execute("SELECT coalesce(max(version), 0) FROM ops.schema_migrations").fetchone()
    return int(row[0]) if row else 0


def migrate(conn: duckdb.DuckDBPyConnection, migrations: list[str] | None = None) -> list[int]:
    """Apply pending migrations in order. Returns versions applied (empty if up to date)."""
    steps = MIGRATIONS if migrations is None else migrations
    conn.execute(_BOOKKEEPING)
    current = schema_version(conn)
    applied: list[int] = []
    for version, sql in enumerate(steps, start=1):
        if version <= current:
            continue
        conn.begin()
        try:
            conn.execute(sql)
            conn.execute("INSERT INTO ops.schema_migrations (version) VALUES (?)", [version])
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        applied.append(version)
    return applied
