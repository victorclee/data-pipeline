from collections.abc import Iterator

import pytest
from structlog.testing import capture_logs

from tlc_weather import db
from tlc_weather.metrics import StageMetric, StageMetrics


@pytest.fixture
def metrics() -> Iterator[StageMetrics]:
    conn = db.connect(":memory:")
    yield StageMetrics(conn)
    conn.close()


def test_record_and_read_back_by_run(metrics: StageMetrics) -> None:
    a = StageMetric("r1", "ingest", "yellow", "2024-01", "downloaded", size_bytes=10, duration_ms=5)
    b = StageMetric("r1", "ingest", "yellow", "2024-02", "skipped", duration_ms=1)
    other = StageMetric("r2", "ingest", "yellow", "2024-01", "skipped", duration_ms=1)

    for m in (a, b, other):
        metrics.record(m)

    assert metrics.for_run("r1") == [a, b]


@pytest.mark.parametrize(("status", "level"), [("downloaded", "info"), ("failed", "error")])
def test_record_also_logs_structured_event(metrics: StageMetrics, status: str, level: str) -> None:
    m = StageMetric("r1", "ingest", "yellow", "2024-01", status, size_bytes=10, duration_ms=5)

    with capture_logs() as logs:
        metrics.record(m)

    assert logs == [
        {
            "event": "stage.done",
            "log_level": level,
            "run_id": "r1",
            "stage": "ingest",
            "feed": "yellow",
            "month": "2024-01",
            "status": status,
            "rows_in": None,
            "rows_out": None,
            "size_bytes": 10,
            "duration_ms": 5,
        }
    ]
