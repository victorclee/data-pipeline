import json
from collections.abc import Iterator
from pathlib import Path

import pytest
import structlog

from tlc_weather import db
from tlc_weather.logconfig import configure_logging, reset_logging
from tlc_weather.metrics import StageMetric, StageMetrics


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    yield
    reset_logging()


def _lines(path: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_events_go_to_run_jsonl_with_run_id(tmp_path: Path) -> None:
    path = configure_logging("r1", tmp_path / "logs")

    structlog.get_logger().info("hello", n=1)

    assert path == tmp_path / "logs" / "run_r1.jsonl"
    [line] = _lines(path)
    assert line["event"] == "hello"
    assert line["n"] == 1
    assert line["run_id"] == "r1"
    assert line["level"] == "info"
    assert "timestamp" in line


def test_events_also_printed_to_stderr(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("r1", tmp_path)

    structlog.get_logger().warning("careful", x=2)

    err = capsys.readouterr().err
    assert "careful" in err
    assert "x=2" in err


def test_stage_metrics_land_in_run_log(tmp_path: Path) -> None:
    path = configure_logging("r1", tmp_path)
    metrics = StageMetrics(db.connect(":memory:"))

    metrics.record(StageMetric("r1", "ingest", "yellow", "2024-01", "failed", duration_ms=3))

    [line] = _lines(path)
    assert (line["event"], line["level"], line["status"]) == ("stage.done", "error", "failed")


def test_reconfigure_for_new_run_writes_new_file(tmp_path: Path) -> None:
    first = configure_logging("r1", tmp_path)
    structlog.get_logger().info("a")
    second = configure_logging("r2", tmp_path)
    structlog.get_logger().info("b")

    assert [line["event"] for line in _lines(first)] == ["a"]
    assert [(line["event"], line["run_id"]) for line in _lines(second)] == [("b", "r2")]
