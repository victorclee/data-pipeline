"""PoliteTransport: an httpx transport that spaces requests out and retries transient errors.

A backfill makes hundreds of requests; CloudFront blocked a fast burst of them with 403 for
every file. Spacing requests keeps us under that, and 429 / 5xx / connection errors get a
few more attempts with exponential backoff (or the server's Retry-After). 403 and 404 are not
retried: the source decides what they mean.
"""

import math
import time
from collections.abc import Callable

import httpx
import structlog

log = structlog.get_logger()

RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
# Failures where a fresh try can succeed. Not ReadTimeout: the client already waited its full
# timeout (120 s), so more tries would stall one unit for minutes.
RETRY_ERRORS = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.ReadError,
    httpx.RemoteProtocolError,
)
MAX_RETRY_AFTER = 60.0


class PoliteTransport(httpx.BaseTransport):
    def __init__(
        self,
        inner: httpx.BaseTransport,
        *,
        min_interval: float = 0.5,
        attempts: int = 4,
        backoff: float = 2.0,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._inner = inner
        self._min_interval = min_interval
        self._attempts = attempts
        self._backoff = backoff
        self._sleep = sleep
        self._clock = clock
        self._last: float | None = None

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        for attempt in range(1, self._attempts + 1):
            last_try = attempt == self._attempts
            self._space_out()
            try:
                response = self._inner.handle_request(request)
            except RETRY_ERRORS as exc:
                if last_try:
                    raise
                self._wait(request, attempt, type(exc).__name__, self._backoff_s(attempt))
                continue
            if response.status_code not in RETRY_STATUSES or last_try:
                return response
            wait = _retry_after(response)
            response.close()
            self._wait(
                request,
                attempt,
                str(response.status_code),
                self._backoff_s(attempt) if wait is None else wait,
            )
        raise AssertionError("unreachable")  # the last attempt always returns or raises

    def _backoff_s(self, attempt: int) -> float:
        return self._backoff * 2.0 ** (attempt - 1)

    def _wait(self, request: httpx.Request, attempt: int, reason: str, seconds: float) -> None:
        log.warning(
            "http.retry", url=str(request.url), attempt=attempt, reason=reason, wait_s=seconds
        )
        self._sleep(seconds)

    def close(self) -> None:
        self._inner.close()

    def _space_out(self) -> None:
        now = self._clock()
        if self._last is not None and now - self._last < self._min_interval:
            self._sleep(self._min_interval - (now - self._last))
        self._last = self._clock()


def _retry_after(response: httpx.Response) -> float | None:
    """Retry-After in seconds, clamped to [0, 60]. None if absent, junk, NaN or infinite."""
    try:
        seconds = float(response.headers["Retry-After"])
    except (KeyError, ValueError):
        return None
    if not math.isfinite(seconds):
        return None
    return min(max(seconds, 0.0), MAX_RETRY_AFTER)
