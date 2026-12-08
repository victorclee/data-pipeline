"""Load step: replace one month of a feed's raw table from its validated file.

Delete the month + insert + ledger advance run in one transaction, so a failure
leaves the previous load (and ledger state) intact. Known columns are renamed to
canonical names and cast; unknown columns are packed into the `_extra` JSON column.
"""

from functools import partial

import duckdb

from tlc_weather.contracts import Contract, check_schema
from tlc_weather.ledger import Ledger, Status
from tlc_weather.metrics import StageMetrics, StageOutcome, run_stage
from tlc_weather.sources import raw_path
from tlc_weather.tlc_source import tlc_filename
from tlc_weather.validate import read_schema

STAGE = "load"

TYPE_SQL: dict[str, str] = {
    "int": "BIGINT",
    "float": "DOUBLE",
    "number": "DOUBLE",
    "timestamp": "TIMESTAMP",
    "string": "VARCHAR",
}


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def raw_table(feed: str) -> str:
    return f"raw.{feed}_trips"


def build_insert(contract: Contract, actual: dict[str, str], path: str) -> str:
    """INSERT ... SELECT mapping file columns to the raw table. Params: month, run_id."""
    check = check_schema(contract, actual)
    if not check.ok:
        raise ValueError("; ".join(check.errors))
    targets: list[str] = []
    exprs: list[str] = []
    for name, spec in contract.columns.items():
        sql_type = TYPE_SQL[spec.type]
        source = check.mapping.get(name)
        targets.append(_ident(name))
        exprs.append(f"CAST({_ident(source)} AS {sql_type})" if source else f"NULL::{sql_type}")
    if check.unknown:
        pairs = ", ".join(f"{_literal(c)}, {_ident(c)}" for c in check.unknown)
        extra = f"json_object({pairs})"
    else:
        extra = "NULL::JSON"
    targets += ["month", "_extra", "_run_id", "_source_file"]
    exprs += ["?", extra, "?", _literal(path)]
    return (
        f"INSERT INTO {raw_table(contract.feed)} ({', '.join(targets)}) "
        f"SELECT {', '.join(exprs)} "
        f"FROM read_parquet({_literal(path)}, hive_partitioning = false)"
    )


def load_month(
    conn: duckdb.DuckDBPyConnection,
    contract: Contract,
    ledger: Ledger,
    metrics: StageMetrics,
    raw_root: str,
    month: str,
    run_id: str,
) -> Status | None:
    """Move a `validated` month to `loaded` (or `failed`). Others are left alone.

    Always writes one stage_metrics row with rows_in (file) and rows_out (inserted).
    """
    body = partial(_load, conn, contract, ledger, raw_root, month, run_id)
    return run_stage(
        metrics, run_id=run_id, stage=STAGE, feed=contract.feed, month=month, body=body
    )


def _load(
    conn: duckdb.DuckDBPyConnection,
    contract: Contract,
    ledger: Ledger,
    raw_root: str,
    month: str,
    run_id: str,
) -> StageOutcome:
    feed = contract.feed
    entry = ledger.get(feed, month)
    if entry is None or entry.status is not Status.VALIDATED:
        return StageOutcome(entry.status if entry else None, "skipped")

    path = raw_path(raw_root, feed, month, tlc_filename(feed, month))
    rows_in: int | None = None
    conn.begin()
    try:
        insert = build_insert(contract, read_schema(conn, path), path)
        counted = conn.execute(
            f"SELECT count(*) FROM read_parquet({_literal(path)}, hive_partitioning = false)"
        ).fetchone()
        rows_in = int(counted[0]) if counted else 0
        conn.execute(f"DELETE FROM {raw_table(feed)} WHERE month = ?", [month])
        inserted = conn.execute(insert, [month, run_id]).fetchone()
        rows_out = int(inserted[0]) if inserted else 0
        ledger.advance(feed, month, Status.LOADED, run_id, row_count=rows_out)
        conn.commit()
    except (duckdb.Error, ValueError) as exc:
        conn.rollback()
        ledger.fail(feed, month, run_id, f"load failed: {exc}")
        return StageOutcome(Status.FAILED, "failed", rows_in=rows_in)
    except BaseException:
        conn.rollback()  # never leave the txn open: later months reuse this connection
        raise
    return StageOutcome(Status.LOADED, "loaded", rows_in=rows_in, rows_out=rows_out)
