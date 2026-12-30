"""The signals and updates of a run, at the places where the workflow sees them.

When the Server hands out a workflow task, it first records ``SignalApplied``
and ``UpdateApplied`` for everything that arrived before. The workflow sees a
message from there on: its handler runs before the workflow goes on past that
place. So workflow code reads the state that history shows before its next
recorded step, and everything that is applied once no recorded step follows.
Replay reads the same state each time.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any


@dataclass
class Message:
    """One applied signal or update."""

    kind: str
    name: str
    #: The history index from which the workflow sees it.
    index: int
    #: The event with its arguments.
    event: Mapping[str, Any]
    update_id: str = ""
    #: The history sequence at which an update was accepted.
    receipt_sequence: int | None = None
    #: Whether the Server also applies this signal if no handler takes it, because a condition was open.
    condition_open: bool = False
    #: The payload of an update's ``UpdateCompleted``, or None if this task has to answer it.
    answer: Mapping[str, Any] | None = None


def without_withdrawn(events: list[Mapping[str, Any]]) -> list[Any]:
    """The history without the events that no longer count, because their signal didn't fit.

    An empty row stays in the place of each, so that every other row keeps its index.
    """
    withdrawn: set[Any] = set()
    for event in events:
        if (event.get("event_type") or event.get("type")) == "SignalRejected":
            withdrawn.update((event.get("payload") or {}).get("withdrawn_history_sequences") or ())
    if not withdrawn:
        return events
    return [
        {**event, "event_type": "SignalRejected", "type": "SignalRejected", "payload": {}}
        if event.get("sequence") in withdrawn else event
        for event in events
    ]


def read(events: Sequence[Mapping[str, Any]]) -> list[Message]:
    """The applied messages of a history, in order."""
    received: dict[str, Mapping[str, Any]] = {}
    accepted: dict[str, Any] = {}
    answers: dict[str, Mapping[str, Any]] = {}
    messages: list[Message] = []
    open_waits: dict[Any, Any] = {}
    for index, event in enumerate(events):
        kind, payload = event.get("event_type") or event.get("type"), event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        wait_id = payload.get("condition_wait_id")
        if kind == "ConditionWaitOpened":
            path = payload.get("parallel_group_path")
            open_waits[wait_id] = path[0].get("parallel_group_id") if path else None
        elif kind == "SelectionResolved":
            open_waits = {wait: group for wait, group in open_waits.items() if group != payload["selection_group_id"]}
        elif wait_id is not None:
            open_waits.pop(wait_id, None)
        if kind == "SignalReceived":
            received.setdefault(_text(payload, "signal_id"), event)
        elif kind == "SignalApplied":
            receipt = received.get(_text(payload, "signal_id"))
            name = _text(payload, "signal_name") or (_text(receipt["payload"], "signal_name") if receipt else "")
            if receipt is not None and name:
                messages.append(Message("signal", name, index, receipt, condition_open=bool(open_waits)))
        elif kind == "UpdateAccepted":
            accepted.setdefault(_text(payload, "update_id"), event.get("sequence"))
        elif kind == "UpdateApplied":
            name, update_id = _text(payload, "update_name"), _text(payload, "update_id")
            if name:
                sequence = accepted.get(update_id, event.get("sequence"))
                messages.append(Message("update", name, index, event, update_id,
                                        sequence if type(sequence) is int else None))
        elif kind == "UpdateCompleted":
            answers.setdefault(_text(payload, "update_id"), payload)
    for message in messages:
        if message.kind == "update":
            message.answer = answers.get(message.update_id)
    return messages


class AppliedMessages:
    """Hands out each message once, when replay reaches its place."""

    def __init__(self, messages: Sequence[Message]) -> None:
        self._left = deque(messages)

    def __bool__(self) -> bool:
        return bool(self._left)

    def before(self, end: int | None) -> Iterator[Message]:
        """What the workflow sees before the history index ``end``, its next recorded step, or every message."""
        while self._left and (end is None or self._left[0].index < end):
            yield self._left.popleft()


def _text(payload: Mapping[str, Any], name: str) -> str:
    value = payload.get(name)
    return value if isinstance(value, str) else ""
