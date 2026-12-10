"""PoliteTransport: an httpx transport that spaces requests out and retries transient errors.

A backfill makes hundreds of requests; CloudFront blocked a fast burst of them with 403 for
every file. Spacing requests keeps us under that, and 429 / 5xx / connection errors get a
few retries with exponential backoff (or the server's Retry-After). 403 and 404 are not
retried: the source decides what they mean.
"""

import time
from collections.abc import Callable

import httpx

RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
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
        for attempt in range(self._attempts):
            last_try = attempt == self._attempts - 1
            self._space_out()
            try:
                response = self._inner.handle_request(request)
            except httpx.TransportError:
                if last_try:
                    raise
                self._sleep(self._backoff * 2**attempt)
                continue
            if response.status_code not in RETRY_STATUSES or last_try:
                return response
            wait = _retry_after(response) or self._backoff * 2**attempt
            response.close()
            self._sleep(wait)
        raise AssertionError("unreachable")  # the last attempt always returns or raises

    def close(self) -> None:
        self._inner.close()

    def _space_out(self) -> None:
        now = self._clock()
        if self._last is not None and now - self._last < self._min_interval:
            self._sleep(self._min_interval - (now - self._last))
        self._last = self._clock()


def _retry_after(response: httpx.Response) -> float | None:
    try:
        return min(float(response.headers["Retry-After"]), MAX_RETRY_AFTER)
    except (KeyError, ValueError):
        return None
