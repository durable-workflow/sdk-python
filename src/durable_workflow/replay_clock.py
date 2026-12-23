"""The workflow's time: the start of the run, then the latest recorded time that the workflow has seen.

The Server records each of these times before the workflow task that reads it, so
the first run and every replay see the same time. It never goes back.
"""
from __future__ import annotations

import functools
from collections.abc import Callable, Mapping
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, ParamSpec, TypeVar

from .errors import NonDeterministicReplayError

_P = ParamSpec("_P")
_T = TypeVar("_T")
ENTRY_SCHEMA = "durable-workflow.worker-replay-clock/v1"
#: The Server records these before the task that goes on with them. The other results,
#: such as a side effect's, it records with the task's answer: too late for the first run.
_RESULTS = frozenset({
    "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
    "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
    "TimerFired", "SelectionResolved", "SelectionOperationCancelled",
})


class Clock:
    def __init__(self, *, as_2_62: bool = False) -> None:
        self.start: datetime | None = None
        self.time: datetime | None = None
        #: As in a run that 2.62 began: ``ctx.now()`` keeps the start.
        self.as_2_62 = as_2_62
        #: Whether the workflow read a time that 2.62 didn't give.
        self.differs = False
        self._entry_differs = False

    def begin(self, start: datetime | None, carrier: Any = None, run_id: str = "") -> None:
        self.start = self.time = start
        entry = _entry(carrier, run_id)
        if self.as_2_62:
            self.time = entry or start
        else:
            self._entry_differs = entry is not None and entry != start

    def advance(self, time: datetime | None) -> None:
        if time is not None and (self.time is None or time > self.time):
            self.time = time

    def see(self, event: Mapping[str, Any]) -> None:
        """The workflow goes on with the result that this event records."""
        payload = event.get("payload")
        local = isinstance(payload, Mapping) and payload.get("execution_mode") == "local"
        if local or (event.get("event_type") or event.get("type")) not in _RESULTS:
            return
        # A step that a redrive took over keeps the time it was first recorded.
        reused = payload.get("reused_recorded_at") if isinstance(payload, Mapping) else None
        self.advance(_time(reused or event.get("timestamp") or event.get("recorded_at")))

    def now(self) -> datetime | None:
        if self.as_2_62:
            return self.start
        self.differs = self.differs or self.time != self.start
        return self.time

    def replay_now(self) -> datetime | None:
        self.differs = self.differs or (self._entry_differs and self.time == self.start)
        return self.time


def _time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        time = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return time.astimezone(timezone.utc) if time.tzinfo is not None else None


def _entry(carrier: Any, run_id: str) -> datetime | None:
    """The start of the run as the workflow task names it: some milliseconds before the recorded one."""
    if (not isinstance(carrier, Mapping) or carrier.get("schema") != ENTRY_SCHEMA
            or carrier.get("workflow_run_id") != run_id):
        return None
    return _time(carrier.get("started_at"))


def choose_now(replay_once: Callable[_P, _T]) -> Callable[_P, _T]:
    """Let a run that 2.62 began go on with the times it had."""

    @functools.wraps(replay_once)
    def run(*args: Any, **kwargs: Any) -> Any:
        call: Callable[..., Any] = replay_once
        workflow_cls, history_events, *rest = args
        events, turns = list(history_events), deepcopy(kwargs.get("tracked_turns"))
        clock = Clock()
        try:
            return call(workflow_cls, events, *rest, **{**kwargs, "clock": clock})
        except NonDeterministicReplayError as error:
            if not clock.differs:
                raise
            if turns is not None:
                vars(kwargs["tracked_turns"]).update(vars(turns))
            try:
                return call(workflow_cls, events, *rest, **{**kwargs, "clock": Clock(as_2_62=True)})
            except NonDeterministicReplayError:
                raise error from None

    return run
