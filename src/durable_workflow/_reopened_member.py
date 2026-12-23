"""A condition in a selection that was opened again, because an input left it false (sdk-python#710).

The Server ends the newest condition wait with every signal, unless the worker
opens the wait again. It records the new opening with a sequence of its own,
outside the selection. For replay it is still the member that the workflow
wrote. The rows of its later openings are therefore read as rows of the first
one, and an end that was followed by a new opening is left out.

Up to 2.62.1, the worker never opened such a wait again, so the condition won
the selection. That winner is in history, and it stays.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

#: Stands in for a row that says nothing about the logical wait.
REOPENED = "SelectionConditionReopened"
_IDENTITY = ("condition_key", "condition_definition_fingerprint")


class ReopenedMembers:
    """What later openings recorded, by the sequence and the ID of the first one."""

    def __init__(self) -> None:
        #: The sequences that the later openings took. Workflow code has no step there.
        self.sequences: frozenset[int] = frozenset()
        #: The first opening's wait ID, with the ID of the newest one.
        self.newest: dict[str, str] = {}


def _member(payload: Mapping[str, Any]) -> tuple[str, int] | None:
    path = payload.get("parallel_group_path")
    entry = path[0] if isinstance(path, list) and path and isinstance(path[0], Mapping) else payload
    group, base, index = (entry.get(f"parallel_group_{name}") for name in ("id", "base_sequence", "index"))
    if (entry.get("parallel_group_mode") != "select" or not isinstance(group, str)
            or type(base) is not int or type(index) is not int):
        return None
    return group, base + index


def read(events: Sequence[dict[str, Any]]) -> tuple[list[dict[str, Any]], ReopenedMembers]:
    """The history with each condition of a selection as one wait. Every row keeps its place."""
    result, members = list(events), ReopenedMembers()
    first: dict[tuple[str, int], Mapping[str, Any]] = {}
    sequences: dict[int, int] = {}
    waits: dict[str, str] = {}
    ended: dict[str, int] = {}
    for index, event in enumerate(events):
        kind, payload = event.get("event_type") or event.get("type"), event.get("payload")
        if not isinstance(payload, Mapping):
            continue
        wait_id, sequence = payload.get("condition_wait_id"), payload.get("sequence")
        if kind == "ConditionWaitOpened" and isinstance(wait_id, str) and type(sequence) is int:
            member = _member(payload)
            opening = first.get(member) if member is not None else None
            if member is not None and sequence == member[1]:
                first.setdefault(member, payload)
            elif opening is not None and _same_wait(opening, payload):
                original = opening["condition_wait_id"]
                sequences[sequence], waits[wait_id] = opening["sequence"], original
                members.newest[original] = wait_id
                result[index] = {**event, "event_type": REOPENED, "payload": {}}
                if original in ended:
                    end = ended.pop(original)
                    result[end] = {**events[end], "event_type": REOPENED, "payload": {}}
                continue
        logical = waits.get(wait_id, wait_id) if isinstance(wait_id, str) else None
        if kind == "ConditionWaitSatisfied" and isinstance(logical, str):
            ended[logical] = index
        changed: dict[str, Any] = {"condition_wait_id": logical} if logical != wait_id else {}
        changed.update((name, sequences[value]) for name in ("sequence", "workflow_sequence")
                       if type(value := payload.get(name)) is int and value in sequences)
        if changed:
            result[index] = {**event, "payload": {**payload, **changed}}
    members.sequences = frozenset(sequences)
    return result, members


def _same_wait(first: Mapping[str, Any], later: Mapping[str, Any]) -> bool:
    occurrence = first.get("condition_wait_occurrence_id")
    return (isinstance(occurrence, str) and occurrence == later.get("condition_wait_occurrence_id")
            and all(first.get(name) == later.get(name) for name in _IDENTITY))
