"""Decide which signals a workflow task had already seen when it opened a condition wait (sdk-python#682).

A signal recorded before a wait either was in the history that the task read, or
arrived while the task ran. Only the first kind had reached the workflow's
handlers before the wait. The recorded wait carries its task's lease time, which
tells the two apart. Without that time, every such signal counts as late.

Earlier releases always counted them as late on replay. A run that went on from
such a replay can hold steps that only this reading explains. It is therefore
tried when the recorded steps contradict the lease times. A contradiction is
raised before anything new runs.
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from datetime import datetime
from typing import Any, ParamSpec, TypeVar, cast

from .errors import NonDeterministicReplayError

INPUT_EVENTS = ("SignalReceived", "UpdateApplied")

_P = ParamSpec("_P")
_R = TypeVar("_R")


def recorded_time(value: Any) -> datetime | None:
    """A recorded time with its zone, or None."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.utcoffset() is not None else None


def event_time(event: Mapping[str, Any]) -> datetime | None:
    """The recorded time of a history event, or None if it has none."""
    value = event.get("timestamp")
    return recorded_time(event.get("recorded_at") if value is None else value)


def seen_by_opening_task(event: Mapping[str, Any], opened: Mapping[str, Any]) -> bool:
    """Whether the task that opened this wait was leased after the event was recorded."""
    task = opened.get("task")
    leased, recorded = recorded_time(task.get("leased_at")) if isinstance(task, Mapping) else None, event_time(event)
    return leased is not None and recorded is not None and recorded <= leased


def _has_seen_input(events: Sequence[Mapping[str, Any]]) -> bool:
    waiting: list[Mapping[str, Any]] = []
    for event in events:
        kind = event.get("event_type") or event.get("type")
        if kind in INPUT_EVENTS:
            waiting.append(event)
        elif kind == "ConditionWaitOpened":
            payload = event.get("payload")
            if isinstance(payload, Mapping) and any(seen_by_opening_task(item, payload) for item in waiting):
                return True
            waiting = []
    return False


def _went_on_after_last_wait(events: Sequence[Mapping[str, Any]]) -> bool:
    """Whether a later step of the workflow is recorded after the last opened wait."""
    opened: int | None = None
    went_on = False
    for event in events:
        kind, payload = event.get("event_type") or event.get("type"), event.get("payload")
        sequence = payload.get("sequence") if isinstance(payload, Mapping) else None
        if kind in INPUT_EVENTS or kind == "SignalApplied" or type(sequence) is not int:
            continue
        if kind == "ConditionWaitOpened":
            opened, went_on = sequence, False
        elif opened is not None and sequence > opened:
            went_on = True
    return went_on


def _waits_again(state: Any, events: Sequence[Mapping[str, Any]]) -> bool:
    """Whether replay stays at a wait although the run has left it."""
    commands = state.outcome.commands
    # A condition of a selection has the other members as later steps.
    return (bool(commands) and hasattr(commands[-1], "condition_wait_occurrence_id")
            and not getattr(commands[-1], "_parallel_group_path", None) and _went_on_after_last_wait(events))


def choose_view(replay_once: Callable[_P, _R]) -> Callable[_P, _R]:
    """Replay with the recorded lease times, and without them if the history contradicts that."""

    @functools.wraps(replay_once)
    def run(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        workflow_cls, history_events, *rest = args
        events = list(cast(Any, history_events))
        call = cast(Any, replay_once)
        if not _has_seen_input(events):
            return cast(_R, call(workflow_cls, events, *rest, **kwargs))
        turns = kwargs.get("tracked_turns")
        earlier = {**kwargs, "signals_by_lease": False, "tracked_turns": deepcopy(turns)}
        contradiction: NonDeterministicReplayError | None = None
        try:
            state = call(workflow_cls, events, *rest, **kwargs)
            if not _waits_again(state, events):
                return cast(_R, state)
        except NonDeterministicReplayError as error:
            contradiction = error
        try:
            state = call(workflow_cls, events, *rest, **earlier)
        except NonDeterministicReplayError as error:
            raise contradiction or error from None
        if turns is not None:
            vars(turns).update(vars(earlier["tracked_turns"]))
        return cast(_R, state)

    return run
