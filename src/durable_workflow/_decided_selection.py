"""A selection that is decided when it begins (durable-workflow/.github#942).

If a condition member already holds, it wins at once, the first one in the list,
and the selection starts nothing. Opened, its wait would miss the signal that
made it true: the Server only wakes a run for a later one.

Up to 2.59.1, a selection opened every member in any case. A selection that was
recorded that way replays as it was recorded.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any


@dataclass
class UnstartedMember:
    """A member that was not started, because another one had already won."""

    #: Return the operation, ready to be yielded.
    start: Callable[[], Any]
    cancelled: bool = False
    ended: bool = False
    value: Any = None
    failure: BaseException | None = None

    def cancel(self) -> None:
        self.cancelled = self.cancelled or not self.ended

    def settle(self, value: Any, *, failed: bool) -> None:
        self.ended = True
        if failed:
            self.failure = value
        else:
            self.value = value


def leaf_count(operation: Any) -> int:
    """How many durable operations a member has, nested groups included."""
    return sum(map(leaf_count, operation)) if isinstance(operation, list) else 1


def opened_occurrences(events: Iterable[Mapping[str, Any]]) -> tuple[frozenset[str], frozenset[Any]]:
    """The occurrence IDs of all recorded condition waits, and the keys of those without an ID."""
    ids: set[str] = set()
    keys_without_id: set[Any] = set()
    for event in events:
        payload = event.get("payload")
        if (event.get("event_type") or event.get("type")) != "ConditionWaitOpened" or not isinstance(payload, Mapping):
            continue
        occurrence = payload.get("condition_wait_occurrence_id")
        if isinstance(occurrence, str):
            ids.add(occurrence)
        else:
            # Histories before 2.15.0.
            keys_without_id.add(payload.get("condition_key"))
    return frozenset(ids), frozenset(keys_without_id)
