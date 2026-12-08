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
