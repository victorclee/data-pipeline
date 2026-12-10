"""PoliteTransport: spaces requests out and retries throttling / server errors."""

import httpx
import pytest
from structlog.testing import capture_logs

from tlc_weather.polite import PoliteTransport


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _client(
    statuses: list[int | Exception],
    clock: Clock,
    *,
    min_interval: float = 0,
    backoff: float = 1,
    attempts: int = 4,
    retry_after: str = "7",
) -> tuple[httpx.Client, list[int]]:
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        item = statuses[min(len(calls), len(statuses)) - 1]
        if isinstance(item, Exception):
            raise item
        headers = {"Retry-After": retry_after} if item == 429 else {}
        return httpx.Response(item, headers=headers)

    transport = PoliteTransport(
        httpx.MockTransport(handler),
        min_interval=min_interval,
        backoff=backoff,
        attempts=attempts,
        sleep=clock.sleep,
        clock=clock.monotonic,
    )
    return httpx.Client(transport=transport), calls


def test_retries_server_errors_with_backoff_then_succeeds() -> None:
    clock = Clock()
    client, calls = _client([503, 502, 200], clock, min_interval=0, backoff=1)

    assert client.get("https://x/f").status_code == 200
    assert len(calls) == 3
    assert clock.sleeps == [1, 2]


def test_honours_retry_after_on_429() -> None:
    clock = Clock()
    client, _ = _client([429, 200], clock, min_interval=0, backoff=1)

    assert client.get("https://x/f").status_code == 200
    assert clock.sleeps == [7]


def test_gives_up_after_max_attempts_and_returns_last_response() -> None:
    clock = Clock()
    client, calls = _client([500], clock, min_interval=0, backoff=1, attempts=3)

    assert client.get("https://x/f").status_code == 500
    assert len(calls) == 3


@pytest.mark.parametrize("status", [200, 403, 404])
def test_no_retry_for_success_or_client_errors(status: int) -> None:
    """403 from CloudFront is a block: retrying in seconds does not help, the month fails."""
    clock = Clock()
    client, calls = _client([status], clock, min_interval=0)

    assert client.get("https://x/f").status_code == status
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("header", "slept"),
    [("-1", 0.0), ("0", 0.0), ("nan", 1.0), ("inf", 1.0), ("soon", 1.0), ("999", 60.0)],
)
def test_odd_retry_after_is_clamped_never_crashes(header: str, slept: float) -> None:
    """Negative / NaN would crash time.sleep; 0 means now; junk falls back to backoff."""
    clock = Clock()
    client, _ = _client([429, 200], clock, min_interval=0, backoff=1, retry_after=header)

    assert client.get("https://x/f").status_code == 200
    assert clock.sleeps == [slept]


@pytest.mark.parametrize(
    "error", [httpx.ConnectError("down"), httpx.ConnectTimeout("slow"), httpx.ReadError("reset")]
)
def test_connection_errors_are_retried_then_raised(error: httpx.TransportError) -> None:
    clock = Clock()
    client, calls = _client([error], clock, min_interval=0, attempts=2)

    with pytest.raises(type(error)):
        client.get("https://x/f")
    assert len(calls) == 2


def test_read_timeout_is_not_retried() -> None:
    """The client already waited its full timeout; 3 more would stall a unit for minutes."""
    clock = Clock()
    client, calls = _client([httpx.ReadTimeout("stuck")], clock, min_interval=0)

    with pytest.raises(httpx.ReadTimeout):
        client.get("https://x/f")
    assert len(calls) == 1


def test_each_retry_is_logged() -> None:
    clock = Clock()
    client, _ = _client([503, httpx.ConnectError("down"), 200], clock, min_interval=0, backoff=1)

    with capture_logs() as logs:
        client.get("https://x/f")

    retries = [e for e in logs if e["event"] == "http.retry"]
    assert [(e["attempt"], e["reason"], e["wait_s"]) for e in retries] == [
        (1, "503", 1),
        (2, "ConnectError", 2),
    ]
    assert retries[0]["url"] == "https://x/f"


def test_requests_are_spaced_by_min_interval() -> None:
    clock = Clock()
    client, _ = _client([200], clock, min_interval=0.5)

    client.get("https://x/a")
    clock.now += 0.2  # caller did a little work
    client.get("https://x/b")

    assert clock.sleeps == [pytest.approx(0.3)]
