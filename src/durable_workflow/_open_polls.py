"""The open polls of a worker, which a stopping worker doesn't walk away from (sdk-python#754)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import TypeVar

# How long the polls of a stopping worker stay open. The Server may just have given one of them a task.
CLOSING_SECONDS = 2.0

_Answer = TypeVar("_Answer")


class OpenPolls:
    """The open polls of one event loop."""

    def __init__(self) -> None:
        self._open: set[asyncio.Future[None]] = set()

    async def answer(self, poll: Awaitable[_Answer]) -> _Answer:
        answered = asyncio.get_running_loop().create_future()
        self._open.add(answered)
        try:
            return await poll
        finally:
            self._open.discard(answered)
            if not answered.done():
                answered.set_result(None)

    async def settle(self, timeout: float = CLOSING_SECONDS) -> None:
        """Wait a short time for what the open polls still bring. The worker must start no new ones."""
        if self._open and timeout > 0:
            await asyncio.wait(set(self._open), timeout=min(CLOSING_SECONDS, timeout))
