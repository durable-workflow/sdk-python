"""Keep staged workflow decisions in the turn that actually ran them."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable, Mapping
from copy import deepcopy
from typing import Any, TypeGuard

from ._workflow_task_history import TrackedWorkflowTaskHistory, WorkflowTaskTurn, _page_identity, _signal_id, _turn
from .errors import DurableWorkflowError, NonDeterministicReplayError

_APPLICATION_EVENTS = frozenset({
    "TimerFired", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut",
    "SignalApplied", "ConditionWaitSatisfied", "ConditionWaitTimedOut", "UpdateApplied", "UpdateCompleted",
})
_EXPLICIT_APPLICATIONS = frozenset({"SignalApplied", "UpdateApplied"})


class UnsupportedStagedWorkflowPatch(DurableWorkflowError):
    """A recorded staged decision requires a compatible workflow registration."""

    def __init__(self, change_id: str, recorded_version: int) -> None:
        super().__init__("Worker lacks support for this patch.")
        self.change_id = change_id
        self.recorded_version = recorded_version


def _valid_patch_id(value: Any) -> TypeGuard[str]:
    if not isinstance(value, str) or not value or value.strip(" \t\n\r\v\0") != value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeError:
        return False
    return True


def _fault(detail: str) -> NonDeterministicReplayError:
    return NonDeterministicReplayError(0, "original logical workflow turn", [], detail=detail)


class WorkflowTurnReplay:
    """Replay cursor over a validated claim and its frozen patch decisions."""

    def __init__(
        self,
        history: TrackedWorkflowTaskHistory,
        claim: Mapping[str, Any],
        staged_patch_ids: Iterable[str],
    ) -> None:
        task_id, attempt, head = _page_identity(claim)
        if (
            task_id != history.task_id
            or attempt != history.workflow_task_attempt
            or head > history.last_history_sequence
            or _turn(claim.get("workflow_task_turn")) != history.current_turn
        ):
            raise _fault("Tracked history does not belong to the workflow claim.")
        if isinstance(staged_patch_ids, str):
            raise ValueError("Staged patch IDs must be a collection of change IDs")
        ids = tuple(staged_patch_ids)
        if any(not _valid_patch_id(change_id) for change_id in ids) or len(set(ids)) != len(ids):
            raise ValueError("Staged patch IDs must be unique nonempty change IDs without surrounding whitespace")
        patch_state = claim.get("staged_workflow_patch_state")
        if (
            not isinstance(patch_state, Mapping)
            or type(patch_state.get("turn_sequence")) is not int
            or patch_state["turn_sequence"] != history.current_turn.turn_sequence
            or not isinstance(patch_state.get("states"), Mapping)
        ):
            raise _fault("The frozen staged patch state does not identify the current workflow turn.")
        for change_id, state in patch_state["states"].items():
            if not _valid_patch_id(change_id) or state not in ("unready", "inactive", "active"):
                raise _fault("The workflow claim contains an invalid staged patch decision.")
            if state != "unready" and change_id not in ids:
                raise _fault("The workflow claim reports readiness for an undeclared staged patch.")

        self._history = history
        self._events = deepcopy(history.events)
        self._declared = frozenset(ids)
        self._states = dict(patch_state["states"])
        self._starts = tuple(turn.history_start_sequence for turn in history.turns)
        self._ordinal = 1
        self._used: set[int] = set()
        self._signals: dict[str, int] = {}
        self._inputs = {item.history_sequence: item.turn_sequence for item in history.applications}
        for sequence in self._inputs:
            event = self._events[sequence - 1]
            if event.get("event_type") not in _APPLICATION_EVENTS:
                raise _fault("A recorded input does not reference a replay-visible application.")
            signal = _signal_id(event)
            if signal is not None:
                if signal in self._signals:
                    raise _fault("A signal has more than one recorded workflow application.")
                self._signals[signal] = sequence
        if history.pending_input is not None:
            item = history.pending_input
            self._inputs[item.history_sequence] = item.turn_sequence
        self._markers: dict[int, int] = {}
        self._validate_history()

    @property
    def current(self) -> WorkflowTaskTurn:
        return self._history.turns[self._ordinal - 1]

    def check_events(self, events: list[dict[str, Any]]) -> None:
        if tuple(events) != self._events:
            raise _fault("Replay events differ from the validated workflow claim snapshot.")
        self._ordinal = 1
        self._used.clear()

    def _validate_history(self) -> None:
        marked_ids: set[str] = set()
        for sequence, event in enumerate(self._events, start=1):
            kind = event.get("event_type")
            if kind in _EXPLICIT_APPLICATIONS and sequence not in self._inputs:
                raise _fault("A recorded workflow application has no logical turn.")
            payload = event.get("payload")
            if (
                kind != "VersionMarkerRecorded" or not isinstance(payload, Mapping)
                or payload.get("staged_workflow_patch") is not True
            ):
                continue
            change_id = payload.get("change_id")
            version = payload.get("version")
            if (
                not _valid_patch_id(change_id) or type(version) is not int or version not in (-1, 1)
                or type(payload.get("min_supported")) is not int or payload["min_supported"] != -1
                or type(payload.get("max_supported")) is not int or payload["max_supported"] != 1
                or change_id in marked_ids
            ):
                raise _fault("A recorded staged patch marker has invalid or repeated decision evidence.")
            ordinal = bisect_left(self._starts, sequence)
            if not ordinal:
                raise _fault("A staged patch marker precedes its authoring workflow turn.")
            end = self._history.turns[ordinal - 1].history_end_sequence
            if end is not None and sequence > end:
                raise _fault("A staged patch marker lies outside its authoring workflow turn.")
            if change_id not in self._declared:
                raise UnsupportedStagedWorkflowPatch(change_id, version)
            marked_ids.add(change_id)
            self._markers[sequence] = ordinal

    def staged(self, change_id: str) -> bool:
        return change_id in self._declared

    def recorded_marker_in_current_turn(self, event: Mapping[str, Any]) -> bool:
        sequence = event["sequence"]
        ordinal = self._markers.get(sequence)
        if ordinal is not None:
            return ordinal == self._ordinal
        end = self.current.history_end_sequence
        return self.current.history_start_sequence < sequence and (end is None or sequence <= end)

    def new_decision(self, change_id: str) -> tuple[int, bool]:
        state = self._states.get(change_id, "unready")
        if self.current.history_end_sequence is not None or state == "unready":
            return -1, False
        return (1 if state == "active" else -1), True

    def apply(self, event: Mapping[str, Any], *, required: bool = False) -> None:
        sequence = event["sequence"]
        if event.get("event_type") == "SignalReceived" and sequence not in self._inputs:
            signal = _signal_id(event)
            if signal is not None:
                sequence = self._signals.get(signal, sequence)
        ordinal = self._inputs.get(sequence)
        if ordinal is None:
            if required:
                raise _fault("Replay consumed an outcome without a recorded or pending turn application.")
            return
        if sequence in self._used:
            return
        if ordinal < self._ordinal:
            raise _fault("Replay applied a durable input after passing its recorded turn.")
        self._used.add(sequence)
        self._ordinal = ordinal

    def require_live_turn(self) -> None:
        if self.current != self._history.current_turn or self._used != self._inputs.keys():
            raise _fault("Replay did not reach the open workflow turn through its recorded input applications.")
