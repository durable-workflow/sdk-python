"""Heartbeats of one activity attempt that outlast an outage of the Server."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import Any

# How long a heartbeat holds the activity up at most. The worker goes on sending it after that.
HOLD_SECONDS = 1.0
# The longest pause between two tries, unless the Server asks for a longer one.
_PAUSE_SECONDS = 1.0
_SLOW_SECONDS = 3.0


# How many seconds the worker still has the workflow task that its requests are about, if the Server said that.
workflow_lease_left: ContextVar[Callable[[], float | None]] = ContextVar("workflow_lease_left", default=lambda: None)


def patience(seconds_left: float, at_most: float) -> float:
    """How long one request waits for its answer, so that a silent one leaves time for another.

    A slow Server needs up to ``_SLOW_SECONDS``. If the worker gave up before that, it would never hear the answer,
    however often it asked.
    """
    return min(at_most, max(_SLOW_SECONDS, seconds_left / 2))


def pause_before(failures: int, error: BaseException) -> float:
    # Imported here because worker imports this module.
    from .worker import _retry_after_delay, _transient_retry_delay

    return max(min(_PAUSE_SECONDS, _transient_retry_delay(failures)), _retry_after_delay(error))


class Heartbeats:
    """Send the newest heartbeat again until the Server answers, and hold the activity up for a second at most."""

    def __init__(self, send: Callable[[dict[str, Any] | None], Awaitable[None]]) -> None:
        self._send = send
        self._newest: dict[str, Any] | None = None
        self._unsent = False
        self._task: asyncio.Task[None] | None = None

    async def send(self, details: dict[str, Any] | None) -> None:
        """Raise what the Server says against this heartbeat, or against an earlier one that it has answered late."""
        self._raise_refusal(self._task)
        self._newest, self._unsent = details, True
        if self._task is None:
            self._task = asyncio.create_task(self._deliver())
            self._task.add_done_callback(lambda task: task.cancelled() or task.exception())
        task = self._task
        await asyncio.wait({task}, timeout=HOLD_SECONDS)
        self._raise_refusal(task)

    def stop(self) -> None:
        """The attempt is over."""
        if self._task is not None:
            self._task.cancel()

    def _raise_refusal(self, task: asyncio.Task[None] | None) -> None:
        if task is None or not task.done():
            return
        if self._task is task:
            self._task = None
        if not task.cancelled():
            task.result()

    async def _deliver(self) -> None:
        from .worker import _unanswered

        failures = 0
        while self._unsent:
            self._unsent = False
            try:
                await self._send(self._newest)
                failures = 0
            except Exception as error:
                if not _unanswered(error):
                    raise
                self._unsent = True
                failures += 1
                await asyncio.sleep(pause_before(failures, error))
