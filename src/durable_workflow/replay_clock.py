"""The workflow's time: the start of the run, then the latest recorded time that the workflow has seen.

The Server records each of these times before the workflow task that reads it, so
the first run and every replay see the same time. It never goes back.
"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

#: The Server records these before the task that goes on with them. The other results,
#: such as a side effect's, it records with the task's answer: too late for the first run.
_RESULTS = frozenset({
    "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled",
    "ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated",
    "TimerFired", "SelectionResolved", "SelectionOperationCancelled",
})


class Clock:
    def __init__(self, start: datetime | None) -> None:
        self.time = start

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


def _time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        time = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return time.astimezone(timezone.utc) if time.tzinfo is not None else None
