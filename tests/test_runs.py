import re
from datetime import UTC, datetime
from pathlib import Path

from conftest import Warehouse

from tlc_weather.runs import finish_run, git_sha, new_run_id, recent_runs, start_run


def test_run_id_is_sortable_utc_timestamp_plus_suffix() -> None:
    run_id = new_run_id(datetime(2026, 12, 8, 19, 5, 3, tzinfo=UTC))

    assert re.fullmatch(r"20261208T190503Z-[0-9a-f]{6}", run_id)


def test_start_then_finish_records_run(wh: Warehouse) -> None:
    start_run(wh.conn, "r1", "run --month 2024-01", "abc123")
    finish_run(wh.conn, "r1", "failed", error="yellow 2024-01: failed")

    [run] = recent_runs(wh.conn)
    assert (run.run_id, run.command, run.status, run.git_sha) == (
        "r1",
        "run --month 2024-01",
        "failed",
        "abc123",
    )
    assert run.error == "yellow 2024-01: failed"
    assert run.finished_at is not None and run.finished_at >= run.started_at


def test_crashed_run_stays_running(wh: Warehouse) -> None:
    start_run(wh.conn, "r1", "run", None)

    [run] = recent_runs(wh.conn)
    assert (run.status, run.finished_at) == ("running", None)


def test_recent_runs_newest_first_and_limited(wh: Warehouse) -> None:
    for i in range(7):
        start_run(wh.conn, f"r{i}", "run", None)

    assert [r.run_id for r in recent_runs(wh.conn, limit=3)] == ["r6", "r5", "r4"]


def test_git_sha_outside_repo_is_none(tmp_path: Path) -> None:
    assert git_sha(tmp_path) is None


def test_git_sha_in_this_repo() -> None:
    sha = git_sha(Path(__file__).resolve().parents[1])
    assert sha is not None and re.fullmatch(r"[0-9a-f]{40}", sha)
