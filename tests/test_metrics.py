from collections.abc import Iterator

import duckdb
import pytest

from tlc_weather.metrics import StageMetric, StageMetrics


@pytest.fixture
def metrics() -> Iterator[StageMetrics]:
    conn = duckdb.connect(":memory:")
    yield StageMetrics(conn)
    conn.close()


def test_record_and_read_back_by_run(metrics: StageMetrics) -> None:
    a = StageMetric("r1", "ingest", "yellow", "2024-01", "downloaded", size_bytes=10, duration_ms=5)
    b = StageMetric("r1", "ingest", "yellow", "2024-02", "skipped", duration_ms=1)
    other = StageMetric("r2", "ingest", "yellow", "2024-01", "skipped", duration_ms=1)

    for m in (a, b, other):
        metrics.record(m)

    assert metrics.for_run("r1") == [a, b]
