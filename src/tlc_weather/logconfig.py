"""Logging setup for one pipeline run.

Every structlog event gets run_id, level and a UTC timestamp, is appended as one JSON
line to <log_dir>/run_<run_id>.jsonl, and is printed readable to stderr.
"""

import json
import sys
from pathlib import Path
from typing import IO, Any

import structlog
from structlog.typing import EventDict, WrappedLogger


class _JsonlTee:
    """Processor: write the event as a JSON line, pass it on unchanged."""

    def __init__(self, path: Path) -> None:
        self._fh: IO[str] = path.open("a", buffering=1)

    def __call__(self, logger: WrappedLogger, method: str, event: EventDict) -> EventDict:
        self._fh.write(json.dumps(event, default=str) + "\n")
        return event

    def close(self) -> None:
        self._fh.close()


_tee: _JsonlTee | None = None


def configure_logging(run_id: str, log_dir: Path) -> Path:
    """Route logs for this run. Safe to call again for a new run. Returns the jsonl path."""
    global _tee
    reset_logging()
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / f"run_{run_id}.jsonl"
    _tee = _JsonlTee(path)
    structlog.contextvars.bind_contextvars(run_id=run_id)
    processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _tee,
        structlog.dev.ConsoleRenderer(colors=False),
    ]
    structlog.configure(
        processors=processors,
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=False,
    )
    return path


def reset_logging() -> None:
    """Close the run log and restore structlog defaults."""
    global _tee
    if _tee is not None:
        _tee.close()
        _tee = None
    structlog.contextvars.clear_contextvars()
    structlog.reset_defaults()
