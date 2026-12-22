"""Decide which authored call a recorded condition wait belongs to (sdk-python#622).

A wait whose condition already holds records nothing. Before 2.56.2, replay
could give that wait the next recorded one, because it compared the key and the
predicate but not the occurrence ID. The already-true wait then returned the
later wait's outcome, often ``False``.

Replay now treats such a wait as unrecorded. Runs that an earlier release took
down the wrong path must still replay, so their recorded steps decide:

- An occurrence that opened again after it timed out was read the earlier way.
  Correct code never reopens a wait that has timed out.
- Otherwise replay tries the corrected reading first. If the recorded steps
  contradict it, replay reads the oldest uncertain waits the earlier way, one
  more each time, because only the oldest part of a history can come from an
  earlier release. The reading that agrees with the history longest is kept.

Before 2.56.3, an already-true wait also took a cancellation that was delivered
at the next wait. Such a wait is uncertain in the same way, and the recorded
cleanup decides (sdk-python#626).

A contradiction is raised before anything new runs, so trying another reading
never repeats a side effect or a local activity.
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, ParamSpec, TypeVar, cast

from ._cooperative_cancellation import DELIVERY_EVENT, CancellationDelivery, after_local_activity
from .errors import NonDeterministicReplayError

OCCURRENCE_PREFIX = "python:condition-wait:"
# Only a history that no reading explains needs this many attempts.
MAX_EARLIER_READINGS = 32

_P = ParamSpec("_P")
_R = TypeVar("_R")


class RecordedArgumentsDiffer(NonDeterministicReplayError):
    """Recorded activity arguments contradict one reading. Never leaves this module's caller."""


@dataclass
class ConditionReading:
    """One attempt to replay a history that holds uncertain condition waits."""

    #: How many of the oldest uncertain waits are read the earlier way.
    earlier: int = 0
    #: Whether recorded activity arguments count as evidence.
    compare_arguments: bool = True
    #: Uncertain waits met so far.
    uncertain: int = 0
    #: The last workflow sequence that agreed with the history.
    agreed_through: int = 0

    def read_earlier(self) -> bool:
        """Count one more uncertain wait, and say whether to read it the earlier way."""
        self.uncertain += 1
        return self.uncertain <= self.earlier


def ordinal(occurrence_id: Any) -> int | None:
    """The authored position in a Python occurrence ID, or None for any other value."""
    if not isinstance(occurrence_id, str) or not occurrence_id.startswith(OCCURRENCE_PREFIX):
        return None
    digits = occurrence_id[len(OCCURRENCE_PREFIX):]
    return int(digits) if digits.isascii() and digits.isdigit() else None


def belongs_to_later_call(opened: Mapping[str, Any], occurrence_id: str | None) -> bool:
    """Whether a recorded wait was authored after the call with ``occurrence_id``.

    Histories without occurrence IDs (before 2.15.0) can't tell.
    """
    recorded, current = ordinal(opened.get("condition_wait_occurrence_id")), ordinal(occurrence_id)
    return recorded is not None and current is not None and recorded > current


def reopened_after_timeout(
    index: int,
    opened: Sequence[Mapping[str, Any]],
    opened_at: Sequence[int],
    resolutions: Mapping[str, str],
    terminal_at: Mapping[str, int],
) -> bool:
    """Whether the recorded wait at ``index`` timed out and its occurrence then opened again."""
    wait_id = opened[index].get("condition_wait_id")
    if not isinstance(wait_id, str) or resolutions.get(wait_id) != "timed_out" or wait_id not in terminal_at:
        return False
    occurrence = opened[index].get("condition_wait_occurrence_id")
    return any(
        opened[later].get("condition_wait_occurrence_id") == occurrence and opened_at[later] > terminal_at[wait_id]
        for later in range(index + 1, len(opened))
    )


def _skips_a_call(events: Sequence[Mapping[str, Any]]) -> bool:
    """Whether some authored wait left no record before a later one opened."""
    seen: set[int] = set()
    for event in events:
        if (event.get("event_type") or event.get("type")) != "ConditionWaitOpened":
            continue
        payload = event.get("payload")
        position = ordinal(payload.get("condition_wait_occurrence_id")) if isinstance(payload, Mapping) else None
        if position is None:
            continue
        seen.add(position)
        if len(seen) <= position:
            return True
    return False


def choose_reading(replay_once: Callable[_P, _R]) -> Callable[_P, _R]:
    """Replay with the reading that agrees with the recorded history longest."""

    @functools.wraps(replay_once)
    def run(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        workflow_cls, history_events, *rest = args
        events = list(cast(Any, history_events))
        turns = kwargs.get("tracked_turns")
        call = cast(Any, replay_once)
        if not _skips_a_call(events):
            return cast(_R, call(workflow_cls, events, *rest, **kwargs))

        def attempt(reading: ConditionReading) -> _R:
            # Replay moves the turn cursor, so each attempt starts from a copy.
            options: dict[str, Any] = {**kwargs, "condition_reading": reading}
            if turns is None:
                return cast(_R, call(workflow_cls, events, *rest, **options))
            options["tracked_turns"] = copied = deepcopy(turns)
            state = call(workflow_cls, events, *rest, **options)
            vars(turns).update(vars(copied))
            return cast(_R, state)

        best: tuple[ConditionReading, NonDeterministicReplayError] | None = None
        earlier = uncertain = 0
        while earlier <= min(uncertain, MAX_EARLIER_READINGS):
            reading = ConditionReading(earlier=earlier)
            try:
                return attempt(reading)
            except NonDeterministicReplayError as error:
                if best is None or reading.agreed_through > best[0].agreed_through:
                    best = reading, error
            uncertain = max(uncertain, reading.uncertain)
            earlier += 1
        assert best is not None
        kept, contradiction = best
        # Changed arguments alone never stop a run, and an earlier release could
        # change its own reading between two tasks. So try the best reading
        # without that evidence, then the others.
        for candidate in (kept.earlier, *(other for other in range(earlier) if other != kept.earlier)):
            try:
                return attempt(ConditionReading(earlier=candidate, compare_arguments=False))
            except NonDeterministicReplayError as error:
                if isinstance(contradiction, RecordedArgumentsDiffer):
                    contradiction = error
        raise contradiction

    return run


def _delivered_after_local_activity(events: Sequence[Mapping[str, Any]]) -> bool:
    for index, event in enumerate(events):
        if (event.get("event_type") or event.get("type")) != DELIVERY_EVENT:
            continue
        payload = event.get("payload")
        if not isinstance(payload, Mapping) or payload.get("call_kind") != "local_activity":
            return False
        return after_local_activity(events, CancellationDelivery.from_payload(payload), index) is not None
    return False


def choose_delivery(replay_once: Callable[_P, _R]) -> Callable[_P, _R]:
    """Move a delivery that was recorded at a local activity the workflow had left (sdk-python#651).

    A cleanup that starts with the same step as the open wait can replay as
    recorded, so that comes first. A contradiction is raised before anything
    new runs.
    """

    @functools.wraps(replay_once)
    def run(*args: _P.args, **kwargs: _P.kwargs) -> _R:
        workflow_cls, history_events, *rest = args
        events = list(cast(Any, history_events))
        call = cast(Any, replay_once)
        if not _delivered_after_local_activity(events):
            return cast(_R, call(workflow_cls, events, *rest, **kwargs))
        moved = {**kwargs, "passed_local_activity": True, "tracked_turns": deepcopy(kwargs.get("tracked_turns"))}
        try:
            return cast(_R, call(workflow_cls, events, *rest, **kwargs))
        except NonDeterministicReplayError as error:
            try:
                state = call(workflow_cls, events, *rest, **moved)
            except NonDeterministicReplayError:
                raise error from None
        turns = kwargs.get("tracked_turns")
        if turns is not None:
            vars(turns).update(vars(moved["tracked_turns"]))
        return cast(_R, state)

    return run
