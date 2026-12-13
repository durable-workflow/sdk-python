"""Read recorded SDK behaviour flags (worker protocol 1.24, sdk-python#516).

A flag ID names one SDK runtime behaviour. The Server records its activation
as ``SdkBehaviorFlagsActivated`` inside the logical workflow turn that
proposed it. The flag applies to every later turn of the run and never to the
emitting turn or the turns before it.

This SDK knows no flags yet, so every recorded flag is unsupported. A claim
whose effective set holds one is released before any workflow code runs, so a
worker that knows the flag can take the same turn. The registry exists so the
first Python flag can be added together with the behaviour it selects.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from ._workflow_task_history import WorkflowTaskTurn
from .errors import UnsupportedSdkBehaviorFlag

CAPABILITY = "sdk_behavior_flags_reader"
PROTOCOL = "1.24"
ACTIVATION_EVENT = "SdkBehaviorFlagsActivated"
EFFECTIVE_MEMBER = "effective_sdk_behavior_flags"
INCOMPATIBILITY_MEMBER = "sdk_behavior_flag_incompatibility"
UNSUPPORTED_REASON = UnsupportedSdkBehaviorFlag.reason

# Flag IDs this SDK can replay, in the ``python.`` namespace. Add an ID only
# together with the behaviour it selects, and keep it while any supported
# history can contain it.
KNOWN_FLAGS: frozenset[str] = frozenset()
_test_flags: frozenset[str] = frozenset()


def known(flag_id: str) -> bool:
    return flag_id in KNOWN_FLAGS or flag_id in _test_flags


@contextmanager
def known_flags_for_tests(*flag_ids: str) -> Iterator[None]:
    """Treat ``flag_ids`` as known while the block runs. Tests only."""
    global _test_flags
    previous = _test_flags
    _test_flags = previous | frozenset(flag_ids)
    try:
        yield
    finally:
        _test_flags = previous


def supports_reader(capabilities: Any) -> bool:
    """Whether a capability map offers or acknowledges the 1.24 reader."""
    entry = capabilities.get(CAPABILITY) if isinstance(capabilities, Mapping) else None
    return (
        isinstance(entry, Mapping) and entry.get("supported") is True
        and entry.get("minimum_protocol_version") == PROTOCOL
    )


@dataclass(frozen=True)
class Activation:
    flag_id: str
    emitting_turn: int
    effective_history_sequence: int

    def effective_at(self, turn: WorkflowTaskTurn) -> bool:
        successor = turn.turn_sequence > self.emitting_turn
        effective = turn.history_start_sequence >= self.effective_history_sequence
        if successor != effective:
            raise ValueError("SDK behavior flag history has an inconsistent activation boundary")
        return effective


def _flag_id(value: Any) -> bool:
    return isinstance(value, str) and bool(value) and value.strip() == value


def activations(events: Sequence[Mapping[str, Any]], turns: Sequence[WorkflowTaskTurn]) -> tuple[Activation, ...]:
    """Validate each activation against its emitting turn, in history order."""
    found: list[Activation] = []
    seen: set[str] = set()
    for event in events:
        if event.get("event_type") != ACTIVATION_EVENT:
            continue
        payload = event.get("payload")
        sequence = event.get("sequence")
        if not isinstance(payload, Mapping):
            raise ValueError("invalid SDK behavior flag activation record")
        turn, cut, added = (payload.get("turn_sequence"), payload.get("effective_history_sequence"),
                            payload.get("added_sdk_behavior_flags"))
        if (
            type(payload.get("schema_version")) is not int or payload["schema_version"] != 1
            or type(turn) is not int or not 1 <= turn <= len(turns)
            or type(cut) is not int or cut != sequence
            or not isinstance(added, list) or not added
        ):
            raise ValueError("invalid SDK behavior flag activation record")
        emitter = turns[turn - 1]
        end = emitter.history_end_sequence
        if end is None or not emitter.history_start_sequence < cut <= end:
            raise ValueError("SDK behavior flag activation is outside its emitting turn")
        for flag_id in added:
            if not _flag_id(flag_id) or flag_id in seen:
                raise ValueError("invalid or repeated SDK behavior flag activation")
            seen.add(flag_id)
            found.append(Activation(flag_id, turn, cut))
    return tuple(found)


def effective(found: Sequence[Activation], turn: WorkflowTaskTurn) -> tuple[Activation, ...]:
    """The activations in force when ``turn`` started, checking every boundary."""
    return tuple(activation for activation in found if activation.effective_at(turn))


def first_unsupported(found: Sequence[Activation], turn: WorkflowTaskTurn, *, live: bool) -> None:
    """Raise for the first unknown flag effective at ``turn``.

    A live claim names its own turn. Offline and read-only replay name the
    first turn the flag applies to, the emitting turn's successor.
    """
    for activation in effective(found, turn):
        if not known(activation.flag_id):
            raise UnsupportedSdkBehaviorFlag(
                activation.flag_id, turn.turn_sequence if live else activation.emitting_turn + 1,
            )


def claimed_flags(value: Any) -> frozenset[str] | None:
    """The claim's ``effective_sdk_behavior_flags``; ``None`` when absent."""
    if value is None:
        return None
    if not isinstance(value, list) or not all(_flag_id(item) for item in value) or len(set(value)) != len(value):
        raise ValueError("invalid effective SDK behavior flag set")
    return frozenset(value)
