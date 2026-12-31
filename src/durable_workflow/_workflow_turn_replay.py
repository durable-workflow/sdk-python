"""Keep staged workflow decisions in the turn that actually ran them."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import Any, TypeGuard

from . import _behavior_flags
from ._nesting import detached
from ._workflow_task_history import TrackedWorkflowTaskHistory, WorkflowTaskTurn, _page_identity, _turn
from .errors import DurableWorkflowError, NonDeterministicReplayError, ServerError

#: The Server records these before the turn that goes on with them.
_OUTCOMES = frozenset({"TimerFired", "ActivityCompleted", "ActivityFailed", "ActivityTimedOut"})
#: A turn records these itself and goes on.
_OWN_EVENTS = frozenset({
    "ConditionWaitSatisfied", "CooperativeCancellationDelivered", "CancellationScopeDelivered",
    "CancellationScopeOpened", "ScopeCancellationRequested", "SelectionOperationCancelled", "SideEffectRecorded",
    "VersionMarkerRecorded", "MemoUpserted", "SearchAttributesUpserted",
})


class UnsupportedStagedWorkflowPatch(DurableWorkflowError):
    """A recorded staged decision requires a compatible workflow registration."""

    def __init__(self, change_id: str, recorded_version: int) -> None:
        super().__init__("Worker lacks support for this patch.")
        self.change_id = change_id
        self.recorded_version = recorded_version


class UndeclaredStagedWorkflowPatch(DurableWorkflowError):
    """Workflow code reached a patch staged on the task queue that this worker doesn't declare (.github#989)."""

    reason = "staged_patch_undeclared"

    def __init__(self, change_ids: Sequence[str], *, patched: bool = True) -> None:
        ids = tuple(dict.fromkeys(change_ids))
        names = ", ".join(f'"{change_id}"' for change_id in ids)
        single = len(ids) == 1
        subject = f"patch {names}" if single else f"one of the patches {names}"
        use_patched = "" if patched else "Use ctx.patched() instead of ctx.get_version() for it. "
        target = names if single else "the staged one"
        super().__init__(
            f"{subject} is staged on the task queue, and the worker's supported_patch_ids doesn't list it. "
            f"{use_patched}Add {target} to supported_patch_ids and deploy the worker again; "
            "the run waits, and goes on then",
        )
        self.change_ids = ids
        self.patched = patched


def undeclared_staged_patch_behind(
    error: BaseException,
    commands: Sequence[Mapping[str, Any]],
    supported_patch_ids: Collection[str],
) -> UndeclaredStagedWorkflowPatch | None:
    """Turn a Server ``staged_workflow_patch_unready`` refusal into an actionable refusal naming the patch ID(s)."""
    if not isinstance(error, ServerError) or error.reason() != "staged_workflow_patch_unready":
        return None
    markers = [
        command for command in commands
        if command.get("type") == "record_version_marker"
        and isinstance(command.get("change_id"), str)
        and command["change_id"] not in supported_patch_ids
    ]
    if not markers:
        return None
    ids = [str(marker["change_id"]) for marker in markers]
    patched = all(marker.get("min_supported") == -1 and marker.get("max_supported") == 1 for marker in markers)
    return UndeclaredStagedWorkflowPatch(ids, patched=patched)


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
        self._events = detached(history.events)
        self._starts = tuple(turn.history_start_sequence for turn in history.turns)
        self._ordinal = 1
        self._inputs = {item.history_sequence: item.turn_sequence for item in history.applications}
        if history.pending_input is not None:
            self._inputs[history.pending_input.history_sequence] = history.pending_input.turn_sequence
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

    def _validate_history(self) -> None:
        marked_ids: set[str] = set()
        for sequence, event in enumerate(self._events, start=1):
            payload = event.get("payload")
            if (
                event.get("event_type") != "VersionMarkerRecorded" or not isinstance(payload, Mapping)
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

    def undeclared_staged_now(self, change_id: str) -> bool:
        """Whether this open turn is making a new decision for a staged patch this worker didn't declare."""
        return (
            not self._read_only
            and self.current.history_end_sequence is None
            and change_id in self._states
            and change_id not in self._declared
        )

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

    def defers_observation(self, event: Mapping[str, Any]) -> bool:
        """Whether no turn has gone on with this outcome yet, so a query doesn't show it."""
        if (
            not self._read_only
            or event.get("event_type") not in _OUTCOMES
            or event["sequence"] in self._inputs
        ):
            return False
        payload = event.get("payload")
        local = isinstance(payload, Mapping) and payload.get("execution_mode") == "local"
        return not local and event["sequence"] > self._starts[-1]

    def enter(self, event: Mapping[str, Any] | None, *, recorded_by_turn: bool = False) -> None:
        """The workflow goes on with this recorded event, or with something that the open turn found."""
        ordinal = len(self._starts)
        if event is not None:
            sequence = event["sequence"]
            payload = event.get("payload")
            if (recorded_by_turn or event.get("event_type") in _OWN_EVENTS
                    or isinstance(payload, Mapping) and payload.get("execution_mode") == "local"):
                ordinal = bisect_left(self._starts, sequence)
            else:
                # The Server names the turn, or it's the first one that starts after the outcome.
                ordinal = self._inputs.get(sequence, bisect_left(self._starts, sequence) + 1)
        self._ordinal = max(self._ordinal, min(ordinal, len(self._starts)))
