"""ops.runs: one row per pipeline invocation (what ran, from which commit, how it ended)."""

import secrets
import subprocess
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb


@dataclass(frozen=True)
class Run:
    run_id: str
    command: str
    status: str
    git_sha: str | None
    error: str | None
    started_at: datetime
    finished_at: datetime | None


def new_run_id(now: datetime | None = None) -> str:
    """Sortable UTC timestamp plus a short random suffix."""
    ts = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}-{secrets.token_hex(3)}"


def git_sha(repo: Path) -> str | None:
    try:
        out = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return out.stdout.strip() if out.returncode == 0 else None


def start_run(conn: duckdb.DuckDBPyConnection, run_id: str, command: str, sha: str | None) -> None:
    conn.execute(
        "INSERT INTO ops.runs (run_id, command, status, git_sha) VALUES (?, ?, 'running', ?)",
        [run_id, command, sha],
    )


def finish_run(
    conn: duckdb.DuckDBPyConnection, run_id: str, status: str, error: str | None = None
) -> None:
    conn.execute(
        "UPDATE ops.runs SET status = ?, error = ?, finished_at = current_timestamp "
        "WHERE run_id = ?",
        [status, error, run_id],
    )


def recent_runs(conn: duckdb.DuckDBPyConnection, limit: int = 5) -> list[Run]:
    rows = conn.execute(
        "SELECT run_id, command, status, git_sha, error, started_at, finished_at "
        "FROM ops.runs ORDER BY started_at DESC, run_id DESC LIMIT ?",
        [limit],
    ).fetchall()
    return [Run(*row) for row in rows]
