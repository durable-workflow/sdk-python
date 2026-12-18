"""The one member a worker's ``SignalReceived`` can gain after it is read.

Server #1878 (``docs/contracts/signal-received-late-sequence.md``): the
recorded event never changes, but a worker's view adds
``payload.workflow_sequence`` once the view holds the signal's application.
Its value is the sequence of the ``SignalApplied`` or ``ConditionWaitSatisfied``
that applied the signal, and it never changes once present.

A sticky suffix, a resumed tail and a tracked prefix all start after the
events the worker already holds, so a retained receipt keeps the form it had
when it was read. Replay binds a receipt whose ``workflow_sequence`` names a
selection-group condition wait to that wait, so a retained receipt must be
brought up to date before it replays like a fresh read (sdk-python #573).
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from typing import Any

from . import _condition_input_order, _condition_resolution_clock

MEMBER = "workflow_sequence"


def _sequence(value: Any) -> int | None:
    return value if type(value) is int else None


def same_event(retained: Any, fresh: Any) -> bool:
    """Whether ``fresh`` is ``retained`` read again, allowing only the late member.

    A retained ``SignalReceived`` without ``workflow_sequence`` and a fresh copy
    that adds an integer ``workflow_sequence`` are the same event. Any other
    difference is a changed history.
    """
    if retained == fresh:
        return True
    if not isinstance(retained, Mapping) or not isinstance(fresh, Mapping):
        return False
    if retained.get("event_type") != "SignalReceived" or retained.keys() != fresh.keys():
        return False
    before, after = retained.get("payload"), fresh.get("payload")
    if not isinstance(before, Mapping) or not isinstance(after, Mapping):
        return False
    if MEMBER in before or _sequence(after.get(MEMBER)) is None:
        return False
    if {name: value for name, value in after.items() if name != MEMBER} != before:
        return False
    return all(retained[name] == fresh[name] for name in retained if name != "payload")


def same_events(retained: Sequence[Any], fresh: Sequence[Any]) -> bool:
    return len(retained) == len(fresh) and all(map(same_event, retained, fresh))


def _strings(*values: Any) -> set[str]:
    return {value for value in values if isinstance(value, str) and value}


def _selection_member(payload: Mapping[str, Any]) -> bool:
    path = payload.get("parallel_group_path")
    entries = [entry for entry in path if isinstance(entry, Mapping)] if isinstance(path, list) else []
    return any(entry.get("parallel_group_mode") == "select" for entry in (*entries, payload))


class _Waits:
    """The run's condition waits whose sequence a late member could name."""

    def __init__(self, history: Sequence[Mapping[str, Any]]) -> None:
        self.selected: set[int] = set()
        self.marked: set[int] = set()
        for event in history:
            payload = event.get("payload")
            if event.get("event_type") != "ConditionWaitOpened" or not isinstance(payload, Mapping):
                continue
            sequence = _sequence(payload.get("sequence"))
            if sequence is None:
                continue
            if _selection_member(payload):
                self.selected.add(sequence)
            # Native consumes a signal for a marked wait without a
            # ConditionWaitSatisfied naming it, and still records the wait's
            # sequence on the signal.
            if _condition_input_order.marked(payload) or _condition_resolution_clock.marked(payload):
                self.marked.add(sequence)


class _Applications:
    """The applying events that arrived after a retained receipt was read."""

    def __init__(self, events: Sequence[Mapping[str, Any]], inputs: Collection[int] | None) -> None:
        self.applied: dict[str, list[tuple[int | None, int | None]]] = {}
        self.satisfied: dict[str, list[tuple[int | None, int | None]]] = {}
        self.cursor_advanced = False
        for event in events:
            payload = event.get("payload")
            if not isinstance(payload, Mapping):
                continue
            kind = event.get("event_type")
            row = (_sequence(event.get("sequence")), _sequence(payload.get("sequence")))
            if kind == "SignalApplied":
                names = _strings(payload.get("signal_id"), payload.get("workflow_command_id"),
                                 event.get("workflow_command_id"))
                for name in names:
                    self.applied.setdefault(name, []).append(row)
            elif kind == "ConditionWaitSatisfied":
                for name in _strings(payload.get("workflow_signal_id"), payload.get("signal_id")):
                    self.satisfied.setdefault(name, []).append(row)
            elif kind == "MessageCursorAdvanced":
                stream = payload.get("stream_key")
                self.cursor_advanced |= isinstance(stream, str) and stream.startswith("instance:")
        self.inputs = inputs

    def candidates(self, receipt: Mapping[str, Any], payload: Mapping[str, Any], waits: _Waits) -> set[int | None]:
        """Every value Native's view of ``receipt`` can now carry; ``None`` is no member."""
        signal = _strings(payload.get("signal_id"))
        names = signal | _strings(payload.get("workflow_command_id"), receipt.get("workflow_command_id"))
        applied = [row for name in names for row in self.applied.get(name, ())]
        satisfied = [row for name in signal for row in self.satisfied.get(name, ())]
        if self.inputs is not None:
            # A tracked page shows the member only once an applying event is
            # one of the snapshot's turn inputs.
            if not any(history in self.inputs for history, _ in (*applied, *satisfied)):
                return {None}
            marked: set[int | None] = set()
        else:
            marked = set(waits.marked)
        applied_sequences = {sequence for _, sequence in applied if sequence is not None}
        satisfied_sequences: set[int | None] = {sequence for _, sequence in satisfied if sequence is not None}
        if applied_sequences:
            # A named signal wait applied it: the signal keeps that sequence.
            return set(applied_sequences)
        if applied:
            # A SignalApplied without a sequence leaves the signal without one
            # when the run declares the signal, and with its condition wait's
            # when only the worker's claim declared the handler.
            return {None} | satisfied_sequences | marked
        if satisfied_sequences:
            return satisfied_sequences
        if self.cursor_advanced and marked:
            return {None} | marked
        return {None}


def refresh_retained(
    history: Sequence[dict[str, Any]], *, retained: int, appended: int, inputs: Collection[int] | None = None,
) -> list[dict[str, Any]] | None:
    """Bring the receipts in ``history[:retained]`` up to date with ``history[appended:]``.

    ``history[:retained]`` was retained from an earlier read and
    ``history[appended:]`` arrived after it. A retained ``SignalReceived``
    without ``workflow_sequence`` gains the member when those later events
    determine it. Returns ``None`` when they do not, and the member would
    decide which selection-group condition wait replay binds the signal to:
    the caller then reads the history again. ``inputs`` are a tracked
    snapshot's turn-input history sequences.
    """
    applications = _Applications(history[appended:], inputs)
    waits = _Waits(history)
    refreshed = list(history)
    for index, receipt in enumerate(history[:retained]):
        payload = receipt.get("payload")
        if receipt.get("event_type") != "SignalReceived" or not isinstance(payload, Mapping) or MEMBER in payload:
            continue
        candidates = applications.candidates(receipt, payload, waits)
        if len(candidates) == 1:
            (sequence,) = candidates
            if sequence is not None:
                refreshed[index] = {**receipt, "payload": {**payload, MEMBER: sequence}}
        elif not waits.selected.isdisjoint(candidates):
            return None
    return refreshed
