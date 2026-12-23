"""Keep staged workflow decisions in the turn that actually ran them."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable, Mapping
from copy import deepcopy
from typing import Any, TypeGuard

from . import _behavior_flags
from ._workflow_task_history import TrackedWorkflowTaskHistory, WorkflowTaskTurn, _page_identity, _signal_id, _turn
from .errors import DurableWorkflowError, NonDeterministicReplayError

_APPLICATION_EVENTS = frozenset({
    "TimerFired", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut",
    "SignalApplied", "ConditionWaitSatisfied", "ConditionWaitTimedOut", "UpdateApplied", "UpdateCompleted",
})
_EXPLICIT_APPLICATIONS = frozenset({"SignalApplied", "UpdateApplied"})
_DEFERRED_OBSERVATIONS = frozenset({
    "TimerFired", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "SignalReceived",
})
_CONDITION_EVALUATION_SOURCES = frozenset({
    "SignalApplied", "UpdateApplied", "UpdateCompleted", "MessageCursorAdvanced",
})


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


def validated_patch_ids(staged_patch_ids: Iterable[str]) -> tuple[str, ...]:
    if isinstance(staged_patch_ids, str):
        raise ValueError("Staged patch IDs must be a collection of change IDs")
    ids = tuple(staged_patch_ids)
    if any(not _valid_patch_id(change_id) for change_id in ids) or len(set(ids)) != len(ids):
        raise ValueError("Staged patch IDs must be unique nonempty change IDs without surrounding whitespace")
    return ids


def _fault(detail: str) -> NonDeterministicReplayError:
    return NonDeterministicReplayError(0, "original logical workflow turn", [], detail=detail)


class WorkflowTurnReplay:
    """Replay cursor over a validated claim and its frozen patch decisions."""

    def __init__(
        self,
        history: TrackedWorkflowTaskHistory,
        claim: Mapping[str, Any] | None,
        staged_patch_ids: Iterable[str],
    ) -> None:
        self._history = history
        self._read_only = claim is None
        ids = validated_patch_ids(staged_patch_ids)
        self._declared = frozenset(ids)
        self._states = self._claim_states(claim) if claim is not None else {}
        self._events = deepcopy(history.events)
        self._condition_evaluation = self._condition_evaluation_boundary(claim)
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
        self._flags = self._validate_behavior_flags(claim)

    def _validate_behavior_flags(self, claim: Mapping[str, Any] | None) -> tuple[_behavior_flags.Activation, ...]:
        # sdk-python#516: bind each activation to its emitting turn, check the
        # claim's effective set, and refuse an unknown flag before any
        # workflow code runs.
        history = self._history
        try:
            found = _behavior_flags.activations(self._events, history.turns)
            for turn in history.turns:
                _behavior_flags.effective(found, turn)
            in_force = {activation.flag_id for activation in _behavior_flags.effective(found, history.current_turn)}
            claimed = (
                _behavior_flags.claimed_flags(claim.get(_behavior_flags.EFFECTIVE_MEMBER))
                if claim is not None else None
            )
        except ValueError as error:
            raise _fault(str(error)) from error
        if claim is not None and (claimed or frozenset()) != in_force:
            raise _fault("Effective SDK behavior flags do not match the claim's logical turn.")
        _behavior_flags.first_unsupported(found, history.current_turn, live=claim is not None)
        return found

    def behavior_flag(self, flag_id: str) -> bool:
        """Whether ``flag_id`` is in force for the turn replay has reached."""
        current = self.current
        return any(
            activation.flag_id == flag_id and activation.effective_at(current) for activation in self._flags
        )

    def _claim_states(self, claim: Mapping[str, Any]) -> dict[str, str]:
        history = self._history
        task_id, attempt, head = _page_identity(claim)
        if (
            task_id != history.task_id
            or attempt != history.workflow_task_attempt
            or head > history.last_history_sequence
            or _turn(claim.get("workflow_task_turn")) != history.current_turn
        ):
            raise _fault("Tracked history does not belong to the workflow claim.")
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
            if state != "unready" and change_id not in self._declared:
                raise _fault("The workflow claim reports readiness for an undeclared staged patch.")
        return dict(patch_state["states"])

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
        if self._read_only or self.current.history_end_sequence is not None or state == "unready":
            return -1, False
        return (1 if state == "active" else -1), True

    def _input_sequence(self, event: Mapping[str, Any]) -> int:
        sequence = event["sequence"]
        if event.get("event_type") == "SignalReceived" and sequence not in self._inputs:
            signal = _signal_id(event)
            if signal is not None:
                sequence = self._signals.get(signal, sequence)
        return int(sequence)

    def defers_observation(self, event: Mapping[str, Any]) -> bool:
        return (
            self._read_only and event.get("event_type") in _DEFERRED_OBSERVATIONS
            and self._input_sequence(event) not in self._inputs
        )

    def _condition_evaluation_boundary(self, claim: Mapping[str, Any] | None) -> str | None:
        if claim is None or claim.get("resume_source_kind") != "condition_input" or len(self._history.turns) < 2:
            return None
        wait_id = claim.get("open_wait_id")
        source_id = claim.get("resume_source_id")
        if not isinstance(wait_id, str) or not wait_id or not isinstance(source_id, str) or not source_id:
            return None
        previous = self._history.turns[-2]
        source = next((event for event in self._events[
            previous.history_start_sequence - 1:previous.history_end_sequence
        ] if event.get("id") == source_id), None)
        if source is None or source.get("event_type") not in _CONDITION_EVALUATION_SOURCES:
            return None
        applications = [
            item.history_sequence for item in self._history.applications
            if item.turn_sequence == previous.turn_sequence and item.history_sequence <= source["sequence"]
            and self._events[item.history_sequence - 1]["event_type"] in _EXPLICIT_APPLICATIONS
        ]
        if source["event_type"] in _EXPLICIT_APPLICATIONS and source["sequence"] not in applications:
            return None
        return wait_id if applications else None

    def enter_condition_evaluation_turn(self, wait_id: str) -> None:
        # A separate evaluation replays the previous turn's committed input
        # before entering the new turn at the condition named by the claim.
        if wait_id == self._condition_evaluation and self._used == self._inputs.keys():
            self._ordinal = self._history.current_turn.turn_sequence

    def apply(self, event: Mapping[str, Any], *, required: bool = False) -> None:
        sequence = self._input_sequence(event)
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

    def at_live_turn(self) -> bool:
        return self.current == self._history.current_turn and self._used == self._inputs.keys()

    def require_live_turn(self) -> None:
        if not self.at_live_turn():
            raise _fault("Replay did not reach the open workflow turn through its recorded input applications.")

    def require_committed_inputs(self) -> None:
        if self._used != self._inputs.keys():
            raise _fault("Replay did not consume the committed input applications in its observation.")
