"""Drain the running workers when the process is asked to stop."""
from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import signal
import sys
import threading
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .worker import Worker

log = logging.getLogger("durable_workflow.worker")

# A program that goes on after its workers have drained gets the signal again
# after this time, because it ended at once without the drain.
_PROGRAM_END_SECONDS = 10.0


class _StopSignals:
    """SIGTERM and SIGINT handling for the workers of the main thread's event loop.

    The first signal drains the workers and a second one ends the process at
    once. A signal that the application handles itself is left alone.
    """

    def __init__(self) -> None:
        self._workers: dict[Worker, asyncio.AbstractEventLoop] = {}
        self._previous: dict[int, Any] = {}
        self._draining: set[asyncio.Task[None]] = set()
        self._received: tuple[int, Any] | None = None

    @contextlib.contextmanager
    def watch(self, worker: Worker) -> Iterator[Callable[[], bool]]:
        """Watch while the worker runs. The callable says whether a signal has stopped it."""
        if threading.current_thread() is not threading.main_thread():
            yield lambda: False
            return
        self._workers[worker] = loop = asyncio.get_running_loop()
        if self._received is None:
            self._install()
        else:
            loop.call_soon(self._drain, worker, signal.Signals(self._received[0]).name)
        try:
            yield lambda: self._received is not None
        finally:
            del self._workers[worker]
            if not self._workers:
                self._restore()
                if self._received is not None:
                    loop.call_later(_PROGRAM_END_SECONDS, self._repeat, *self._received)
                    self._received = None

    def _install(self) -> None:
        for number in (signal.SIGTERM, signal.SIGINT):
            handler = signal.getsignal(number)
            if number not in self._previous and _is_default(handler):
                self._previous[number] = handler
                signal.signal(number, self._handle)

    def _restore(self) -> None:
        for number, handler in self._previous.items():
            if signal.getsignal(number) in (self._handle, signal.SIG_DFL):
                signal.signal(number, handler)
        self._previous.clear()

    def _handle(self, number: int, _frame: Any) -> None:
        self._received = (number, self._previous.get(number))
        for ours in self._previous:
            if signal.getsignal(ours) == self._handle:
                signal.signal(ours, signal.SIG_DFL)
        for worker, loop in list(self._workers.items()):
            loop.call_soon_threadsafe(self._drain, worker, signal.Signals(number).name)

    def _drain(self, worker: Worker, name: str) -> None:
        message = (
            f"worker {worker.worker_id} got {name}: it takes no new tasks and finishes the running ones, "
            f"for at most {worker._shutdown_timeout:g} s; a second signal ends it at once"
        )
        log.info(message)
        if not log.hasHandlers():
            print(message, file=sys.stderr, flush=True)
        task = asyncio.get_running_loop().create_task(worker.stop())
        self._draining.add(task)
        task.add_done_callback(self._drained)

    def _drained(self, task: asyncio.Task[None]) -> None:
        self._draining.discard(task)
        if not task.cancelled():
            # run() raises the same error to the application.
            task.exception()

    @staticmethod
    def _repeat(number: int, handler: Any) -> None:
        if signal.getsignal(number) == handler:
            signal.raise_signal(number)


def _is_default(handler: Any) -> bool:
    if handler in (signal.SIG_DFL, signal.default_int_handler):
        return True
    # asyncio.run() turns SIGINT into a cancellation of the main task.
    return (isinstance(handler, functools.partial)
            and getattr(handler.func, "__qualname__", "") == "Runner._on_sigint")


stop_signals = _StopSignals()
