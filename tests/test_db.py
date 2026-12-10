import json
from pathlib import Path

import duckdb
import pytest

from tlc_weather.db import MIGRATIONS, connect, migrate, schema_version


def _tables(conn: duckdb.DuckDBPyConnection) -> set[str]:
    rows = conn.execute(
        "SELECT table_schema || '.' || table_name FROM information_schema.tables"
    ).fetchall()
    return {r[0] for r in rows}


def test_connect_creates_full_schema_on_fresh_db(tmp_path: Path) -> None:
    conn = connect(str(tmp_path / "w.duckdb"))

    assert schema_version(conn) == len(MIGRATIONS)
    assert {"ops.ledger", "ops.stage_metrics", "ops.schema_migrations"} <= _tables(conn)


def test_migrate_is_idempotent(tmp_path: Path) -> None:
    path = str(tmp_path / "w.duckdb")
    connect(path).close()

    conn = connect(path)

    assert migrate(conn) == []
    assert schema_version(conn) == len(MIGRATIONS)


def test_old_db_gets_only_pending_migrations() -> None:
    conn = duckdb.connect(":memory:")
    steps = ["CREATE TABLE t (a INT)", "ALTER TABLE t ADD COLUMN b INT"]
    migrate(conn, steps[:1])

    applied = migrate(conn, steps)

    assert applied == [2]
    assert [r[0] for r in conn.execute("DESCRIBE t").fetchall()] == ["a", "b"]


def test_failed_migration_rolls_back_and_keeps_version() -> None:
    conn = duckdb.connect(":memory:")
    steps = ["CREATE TABLE t (a INT)", "CREATE TABLE u (x INT); SELECT * FROM missing"]
    migrate(conn, steps[:1])

    with pytest.raises(duckdb.Error):
        migrate(conn, steps)

    assert schema_version(conn) == 1
    assert "main.u" not in _tables(conn)


@pytest.mark.parametrize("feed", ["yellow", "green"])
def test_congestion_fee_moves_out_of_extra_on_upgrade(feed: str) -> None:
    """Months loaded before the column existed had the fee in _extra; the ledger never
    reloads them, so the migration itself must move it."""
    conn = duckdb.connect(":memory:")
    migrate(conn, MIGRATIONS[:5])  # before cbd_congestion_fee was a column
    conn.execute(
        f"INSERT INTO raw.{feed}_trips (month, _run_id, _extra) VALUES "
        """('2025-03', 'r', '{"cbd_congestion_fee": 0.75, "request_source": "app"}'), """
        """('2025-03', 'r', '{"cbd_congestion_fee": 1.5}'), """
        """('2024-03', 'r', NULL)"""
    )

    migrate(conn)

    rows = conn.execute(
        f"SELECT cbd_congestion_fee, _extra FROM raw.{feed}_trips ORDER BY month DESC, 1"
    ).fetchall()
    assert [(fee, None if extra is None else json.loads(extra)) for fee, extra in rows] == [
        (0.75, {"request_source": "app"}),
        (1.5, None),  # nothing else was in _extra
        (None, None),
    ]
