"""How long the Server has refused each kind of a worker's requests."""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable

from .errors import WorkerTokenRefused

DEFAULT_REFUSED_TOKEN_TIMEOUT_SECONDS = 300.0


def refused_token_timeout(value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value) or value < 0:
        raise ValueError("refused_token_timeout must be a finite number of seconds that is at least 0")
    return float(value)


class RefusedToken:
    """Counts each kind of request by itself.

    A worker whose heartbeats are refused isn't well because its polls
    succeed. Any answer below 500 other than 401 and 403 comes from a Server
    that has accepted the token. A 5xx answer or a lost connection says nothing
    about the token. Answers also arrive from the query thread.
    """

    def __init__(self, timeout: float, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._timeout = timeout
        self._clock = clock
        self._lock = threading.Lock()
        self._refused_since: dict[str, float] = {}

    def answered(self, route: str, status: int) -> WorkerTokenRefused | None:
        """The error to stop with, once this kind has been refused for the whole time."""
        with self._lock:
            if status not in (401, 403):
                if status < 500:
                    self._refused_since.pop(route, None)
                return None
            now = self._clock()
            lasted = now - self._refused_since.setdefault(route, now)
        return WorkerTokenRefused(route, status, lasted) if lasted >= self._timeout else None
