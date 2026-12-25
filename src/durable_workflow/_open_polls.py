"""The open polls of a worker, which end soon after the worker stops (sdk-python#754)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import Any, TypeVar

import httpx

# Bounds the last question of a stopping worker when the Server is slow or away.
CLOSING_SECONDS = 3.0
_ANSWER_SECONDS = 2.0

_Answer = TypeVar("_Answer")

_stop: ContextVar[asyncio.Event | None] = ContextVar("durable_workflow_poll_stop", default=None)


class OpenPolls:
    """The open polls of one event loop."""

    def __init__(self, stop: asyncio.Event) -> None:
        self.stop = stop
        self._open: set[asyncio.Future[None]] = set()

    async def answer(self, poll: Awaitable[_Answer]) -> _Answer:
        closed = asyncio.get_running_loop().create_future()
        self._open.add(closed)
        token = _stop.set(self.stop)
        try:
            return await poll
        finally:
            _stop.reset(token)
            self._open.discard(closed)
            if not closed.done():
                closed.set_result(None)

    async def close(self, timeout: float = CLOSING_SECONDS) -> None:
        """Wait until each poll said what it got. The worker has to be stopping."""
        if self._open:
            await asyncio.wait(set(self._open), timeout=min(CLOSING_SECONDS, timeout))


async def send_until_stop(
    send: Callable[[Any, float], Awaitable[httpx.Response]], body: Any, timeout: float,
) -> httpx.Response:
    """Send a poll. When the worker stops, close it and send it again with a wait of 0 seconds.

    The Server may have given the closed poll a task that is still on its way. It gives the same
    task to the same ``poll_request_id``, so the worker can finish it or give it back.
    """
    stop = _stop.get()
    if stop is None:
        return await send(body, timeout)
    if not stop.is_set():
        poll = asyncio.ensure_future(send(body, timeout))
        stopping = asyncio.ensure_future(stop.wait())
        try:
            await asyncio.wait({poll, stopping}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for waiting in (poll, stopping):
                waiting.cancel()
            await asyncio.wait({poll, stopping})
        if not poll.cancelled():
            return poll.result()
    return await send({**body, "timeout_seconds": 0}, min(timeout, _ANSWER_SECONDS))
