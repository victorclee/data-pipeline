"""`pipeline` CLI: thin shell over core. Paths default to the current directory."""

import logging
from pathlib import Path
from typing import Annotated

import duckdb
import httpx
import structlog
import typer
from fsspec.implementations.local import LocalFileSystem

from tlc_weather import core, db
from tlc_weather.contracts import load_contract
from tlc_weather.logconfig import configure_logging
from tlc_weather.runs import finish_run, git_sha, new_run_id, start_run
from tlc_weather.tlc_source import TlcSource
from tlc_weather.weather_source import OpenMeteoSource

app = typer.Typer(no_args_is_help=True, add_completion=False)
log = structlog.get_logger()

Warehouse = Annotated[Path, typer.Option(help="DuckDB warehouse file.")]


def _month(value: str) -> str:
    try:
        return core.parse_month(value)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc


@app.command()
def run(
    month: Annotated[str, typer.Option(callback=_month, help="Month to process, YYYY-MM.")],
    data_dir: Annotated[Path, typer.Option(help="Raw files land in <data-dir>/raw.")] = Path(
        "data"
    ),
    warehouse: Warehouse = Path("warehouse.duckdb"),
    log_dir: Annotated[Path, typer.Option(help="Run logs (jsonl) and dbt artifacts.")] = Path(
        "logs"
    ),
    project_dir: Annotated[Path, typer.Option(help="Repo root (contracts/, transform/).")] = Path(
        "."
    ),
    skip_transform: Annotated[bool, typer.Option(help="Load raw only, skip dbt build.")] = False,
) -> None:
    """Ingest + validate + load yellow, green M and weather M, M+1, then dbt build.

    Exit 1 on any failure.
    """
    run_id = new_run_id()
    log_path = configure_logging(run_id, log_dir)
    conn = db.connect(str(warehouse))
    start_run(conn, run_id, f"run --month {month}", git_sha(project_dir))
    try:
        try:
            with httpx.Client(timeout=120, follow_redirects=True) as http:
                results = core.run_month(
                    conn,
                    month,
                    run_id,
                    raw_root=str(data_dir / "raw"),
                    tlc=[
                        core.TlcFeed(
                            load_contract(project_dir / "contracts" / f"{feed}.yaml"),
                            TlcSource(feed, http),
                        )
                        for feed in core.TLC_FEEDS
                    ],
                    weather=OpenMeteoSource(http),
                    fs=LocalFileSystem(),
                )
        finally:
            conn.close()  # dbt opens the warehouse itself
        transformed = skip_transform or core.run_transform(
            warehouse, project_dir / "transform", log_dir / "dbt", run_id=run_id, month=month
        )
    except BaseException as exc:
        try:
            _finish(warehouse, run_id, "error", f"{type(exc).__name__}: {exc}")
        except duckdb.Error as db_exc:  # keep the original exception, not the lock error
            log.error("run.not_finished", error=str(db_exc))
        raise

    problems = [f"{r.feed} {r.month}: {r.error or 'failed'}" for r in results if r.failed]
    if not transformed:
        problems.append("dbt build failed")
    _finish(warehouse, run_id, "failed" if problems else "ok", "; ".join(problems) or None)

    for r in results:
        state = r.error or (r.status.value if r.status else "not published")
        typer.echo(f"{r.feed:<8} {r.month:<8} {state}")
    if not skip_transform:
        typer.echo(f"dbt build: {'ok' if transformed else 'FAILED'}")
    typer.echo(f"run {run_id}: {'FAILED' if problems else 'ok'}  (log: {log_path})")
    log.log(logging.ERROR if problems else logging.INFO, "run.done", problems=problems)
    raise typer.Exit(1 if problems else 0)


def _finish(warehouse: Path, run_id: str, status: str, error: str | None) -> None:
    conn = db.connect(str(warehouse))
    try:
        finish_run(conn, run_id, status, error)
    finally:
        conn.close()


@app.command()
def status(warehouse: Warehouse = Path("warehouse.duckdb")) -> None:
    """Ledger per feed/month with raw row counts, latest loaded month, recent runs."""
    conn = db.connect(str(warehouse))
    report = core.status(conn)
    conn.close()

    typer.echo(f"{'feed':<8} {'month':<8} {'status':<10} {'raw_rows':>8} {'tries':>5}  detail")
    for u in report.units:
        rows = "-" if u.raw_rows is None else str(u.raw_rows)
        detail = u.error or u.note or ""
        typer.echo(
            f"{u.feed:<8} {u.month:<8} {u.status.value:<10} {rows:>8} {u.attempts:>5}  {detail}"
        )
    latest = ", ".join(f"{f} {m}" for f, m in sorted(report.latest_loaded.items()))
    typer.echo(f"\nlatest loaded: {latest or 'none'}")
    typer.echo("\nrecent runs")
    for r in report.runs:
        typer.echo(f"{r.run_id}  {r.status:<8} {r.command}  {r.error or ''}")
