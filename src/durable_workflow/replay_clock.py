"""Business replay time from supported consumed boundaries, without wall time."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import gc
import re
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, ParamSpec, TypeGuard, TypeVar

from . import _condition_resolution_clock as _condition_resolution
from ._condition_input_order import marked as _ordered_condition
from .errors import ReplayClockUnavailable
from .replay_clock_math import canonical_milliseconds, from_canonical_milliseconds

_P = ParamSpec("_P")
_T = TypeVar("_T")
_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
    r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
)
_ACTIVITY_TERMINALS = frozenset({"ActivityCompleted", "ActivityFailed", "ActivityTimedOut", "ActivityCancelled"})
_CHILD_TERMINALS = frozenset({"ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated"})
_CHILD_IDENTITIES = ("child_call_id", "child_workflow_instance_id", "child_workflow_run_id", "child_workflow_type")
_CHILD_EVENTS = frozenset({"ChildWorkflowScheduled", "ChildRunStarted", *_CHILD_TERMINALS})
_CHILD_FAMILY = "child workflow"
_REUSE_FIELDS = ("reused_from_run_id", "reused_recorded_at", "reused_activity_execution_id")
# Core's reused-evidence fields for a condition resolution clock (workflow#1370).
_CONDITION_REUSE_FIELDS = ("reused_from_run_id", "reused_recorded_at")
_GROUP_FIELDS = ("parallel_group_id", "parallel_group_kind", "parallel_group_base_sequence",
                 "parallel_group_size", "parallel_group_index")
_SELECTION_FIELDS = ("selection_member_key", "selection_member_index", "selection_member_base_sequence",
                     "selection_member_size", "selection_member_kind")
_GroupMember = tuple[int | None, int, str | int, Sequence[Mapping[str, Any]] | None]
ENTRY_SCHEMA = "durable-workflow.worker-replay-clock/v1"
_ENTRY_SOURCES = frozenset({"run_started_at", "redrive_replayed_started_at"})
_ENTRY_INSTANT = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", re.ASCII)
_CONDITION_ROWS = frozenset({
    "ConditionWaitOpened", "ConditionWaitSatisfied", "ConditionWaitTimedOut", "ConditionWaitCancelled",
    "TimerScheduled", "TimerFired", "TimerCancelled",
})
_SCALAR_GROUP_FIELDS = ("parallel_group", "parallel_group_id", "selection_group", *_SELECTION_FIELDS)


@dataclass(frozen=True)
class EntryInstant:
    """A validated ``WorkerReplayClock`` v1 carrier from a workflow task (server#1156)."""

    started_at: datetime
    source: str


def entry_instant(carrier: Any, run_id: str) -> EntryInstant | None:
    """Validate a task's ``replay_clock`` object; anything unproved is absent.

    The object is the Server's only availability signal. Its run must be the
    task's run and its instant is strict UTC with six fractional digits. No
    other time (lease, dispatch, history insertion or wall time) substitutes.
    """
    # The v1 schema forbids additional properties, so the key set is exact.
    if not isinstance(carrier, Mapping) or set(carrier) != {"schema", "workflow_run_id", "started_at", "source"}:
        return None
    source = carrier["source"]
    if carrier["schema"] != ENTRY_SCHEMA or not isinstance(source, str) or source not in _ENTRY_SOURCES:
        return None
    if not _identity(run_id) or carrier["workflow_run_id"] != run_id:
        return None
    value = carrier["started_at"]
    if not isinstance(value, str) or _ENTRY_INSTANT.fullmatch(value) is None:
        return None
    try:
        started_at = datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return EntryInstant(started_at, source)


def _task() -> object | None:
    try:
        return asyncio.current_task()
    except RuntimeError:
        return None


@dataclass(frozen=True)
class _Frame:
    owner: object | None
    time: datetime | None
    thread: int
    task: object | None
    entry: bool = False


_ACTIVE: ContextVar[_Frame | None] = ContextVar("business_replay_clock", default=None)
_DISCARD = threading.local()


@contextlib.contextmanager
def execution_scope(owner: object | None, time: datetime | None, *, entry: bool = False) -> Iterator[None]:
    token = _ACTIVE.set(_Frame(owner, time, threading.get_ident(), _task(), entry))
    try:
        yield
    finally:
        _ACTIVE.reset(token)


def isolated(function: Callable[_P, _T]) -> Callable[_P, _T]:
    """Nested reconstruction and its unqualified callbacks cannot borrow time."""
    @functools.wraps(function)
    def invoke(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        with execution_scope(None, None):
            return function(*args, **kwargs)
    return invoke


def discarded(function: Callable[_P, _T]) -> Callable[_P, _T]:
    """Synchronous disposal cannot borrow an active business clock."""
    @functools.wraps(function)
    def invoke(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        # Finalizers can interrupt a ContextVar update. Do not write another
        # ContextVar here or move generator cleanup away from its own tokens.
        previous = getattr(_DISCARD, "active", False)
        _DISCARD.active = True
        try:
            return function(*args, **kwargs)
        finally:
            _DISCARD.active = previous
    return invoke


def _collection(phase: str, info: Mapping[str, int]) -> None:
    # Cyclic GC finalizes unreachable objects in an unspecified order, so a
    # discarded workflow generator can be closed by its own finalizer before
    # the replay lifetime that would close it inside ``discarded``. Code that
    # the collector runs is disposal on the collecting thread, never workflow
    # progress, and must not borrow whichever clock happens to be active.
    _DISCARD.collecting = phase == "start"


gc.callbacks.append(_collection)


def read(owner: object) -> datetime:
    frame = _ACTIVE.get()
    if (getattr(_DISCARD, "active", False) or getattr(_DISCARD, "collecting", False)
        or frame is None or frame.owner is not owner
        or frame.thread != threading.get_ident() or frame.task is not _task()):
        raise ReplayClockUnavailable()
    if frame.time is None:
        clock = getattr(owner, "_business_clock", None)
        if frame.entry and isinstance(clock, BusinessReplayClock):
            clock.entry_read_unavailable()
        raise ReplayClockUnavailable()
    return frame.time


def _time(value: Any) -> datetime | None:
    if not isinstance(value, str) or _TIMESTAMP.fullmatch(value) is None:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def _kind(event: Mapping[str, Any]) -> str | None:
    value = event.get("event_type") or event.get("type")
    if "event_type" in event and "type" in event and event["event_type"] != event["type"]:
        return None
    return value if isinstance(value, str) and value else None


def _recorded_value(event: Mapping[str, Any]) -> Any:
    return event.get("timestamp") if "timestamp" in event else event.get("recorded_at")


def _sequence(payload: Mapping[str, Any]) -> int | None:
    value = payload.get("sequence")
    if type(value) is not int or value < 1:
        return None
    if "workflow_sequence" in payload:
        alias = payload["workflow_sequence"]
        if type(alias) is not int or alias != value:
            return None
    return value


def _condition_sequence(event: Mapping[str, Any]) -> int | None:
    """Core's ``eventSequence``: payload ``sequence``, ``workflow_sequence``, then the event's own."""
    payload = event.get("payload")
    sources = [payload.get(key) for key in ("sequence", "workflow_sequence")] if isinstance(payload, Mapping) else []
    for value in (*sources, event.get("sequence")):
        if type(value) is int:
            return value
        if isinstance(value, str) and value.isascii() and value.lstrip("-").isdigit():
            return int(value)
    return None


def _history_order(earlier: Mapping[str, Any], later: Mapping[str, Any]) -> bool:
    """Both rows carry integer history sequences, and the opening's is lower (Core)."""
    first, second = earlier.get("sequence"), later.get("sequence")
    return type(first) is int and type(second) is int and first < second


def _identity(value: Any) -> TypeGuard[str]:
    return isinstance(value, str) and bool(value.strip())


def _declares_redrive(event: Mapping[str, Any]) -> bool:
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        return False
    # A conflicting kind alias invalidates authority; it must not erase a
    # recognizable redrive envelope and turn it into ordinary history.
    aliases = (event.get("event_type"), event.get("type"))
    if "StartAccepted" in aliases and payload.get("outcome") == "redriven":
        return True
    return "WorkflowStarted" in aliases and (
        payload.get("recovery_kind") == "redrive"
        or "replayed_started_at" in payload or "resume_step_sequence" in payload
    )


def _all_group_mode(payload: Mapping[str, Any]) -> bool:
    return (payload.get("parallel_group_mode") in (None, "all")
            and all(payload.get(field) is None for field in _SELECTION_FIELDS))


def _group_entry_matches(actual: Mapping[str, Any], expected: Mapping[str, Any]) -> bool:
    return _all_group_mode(actual) and all(
        type(actual.get(field)) is type(expected[field]) and actual.get(field) == expected[field]
        for field in _GROUP_FIELDS
    )


def _group_payload_matches(payload: Mapping[str, Any], expected: Sequence[Mapping[str, Any]]) -> bool:
    if (not expected or not _all_group_mode(payload)
        or payload.get("execution_mode") not in (None, "remote") or payload.get("local_activity") is True
        or payload.get("cancellation_scope_id") not in (None, "root")
        or payload.get("selection_group") is not None or payload.get("parallel_group") is not None):
        return False
    path = payload.get("parallel_group_path")
    if path in (None, []):
        return len(expected) == 1 and _group_entry_matches(payload, expected[0])
    if not isinstance(path, list) or len(path) != len(expected):
        return False
    if not all(isinstance(entry, Mapping) and _group_entry_matches(entry, wanted)
               for entry, wanted in zip(path, expected, strict=True)):
        return False
    # Top-level fields are aliases for the innermost path entry. A partial
    # alias may not contradict the complete path or coerce its counter types.
    return all(field not in payload or (
        type(payload[field]) is type(expected[-1][field]) and payload[field] == expected[-1][field]
    ) for field in _GROUP_FIELDS)


def _group_event_time(event: Mapping[str, Any], *, public_history: bool = False) -> datetime | None:
    # Core's settled all-group paths use these model fields.
    if public_history and "recorded_at" not in event and "created_at" not in event:
        # Native exports the same recorded parent-history instant as timestamp.
        return _time(event.get("timestamp"))
    value = event.get("recorded_at")
    time = _time(event.get("created_at") if value is None else value)
    if "timestamp" in event and _time(event["timestamp"]) != time:
        return None
    return time


def _group_time(
    events: Sequence[tuple[Mapping[str, Any], str]], failed_member: int | None,
) -> datetime | None:
    candidates: list[tuple[int, datetime, int]] = []
    for offset, (event, success_kind) in enumerate(events):
        failed = _kind(event) != success_kind
        if failed != (failed_member is not None):
            if failed:
                return None
            continue  # Successful siblings do not choose the failure clock.
        # Native's public history projects recorded_at as timestamp for every
        # event type. A bare activity timestamp without that row shape is
        # still insufficient to prove the consumed instant.
        sequence = event.get("sequence")
        native_export = type(sequence) is int and sequence > 0 and "principal" in event
        time = _group_event_time(
            event, public_history=native_export or success_kind in {"TimerFired", "ChildRunCompleted"},
        )
        milliseconds = canonical_milliseconds(time) if time is not None else None
        if time is None or milliseconds is None:
            return None
        candidates.append((milliseconds, time, offset))
    if not candidates:
        return None
    if failed_member is not None:
        winner = min(candidates, key=lambda candidate: candidate[0])
        # Preserve the existing SDK exception when the canonical-v1 selector
        # chooses another member. That open outcome gap has no clock authority.
        return from_canonical_milliseconds(winner[0]) if winner[2] == failed_member else None
    # max retains the first descriptor on equal canonical milliseconds. Keep its
    # full event precision, never the last row or a maximum over all history.
    return max(candidates, key=lambda candidate: candidate[0])[1]


class BusinessReplayClock:
    """Index identities once, then read time only at qualified consumption."""

    def __init__(
        self, events: Sequence[Mapping[str, Any]], workflow_id: str, run_id: str,
        *, sequence_claim: Callable[[Mapping[str, Any]], int | None],
        entry: EntryInstant | None = None,
    ) -> None:
        self.events = events
        self._by_sequence: dict[int, list[int]] = {}
        self._child_calls: dict[str, list[int]] = {}
        self._activity_executions: dict[str, list[int]] = {}
        self._timer_ids: dict[str, list[int]] = {}
        self._source_run: str | None = None
        self._resume_step: int | None = None
        self._redrive_inserted: datetime | None = None
        self._redrive_declared = any(_declares_redrive(event) for event in events)
        starts = [index for index, event in enumerate(events) if _kind(event) == "WorkflowStarted"]
        self.initial: tuple[int | None, datetime | None] = (None, None)
        if len(starts) == 1:
            index = starts[0]
            payload = events[index].get("payload")
            if (isinstance(payload, Mapping) and self._start_prefix(index, payload)
                and self._redrive_start(index, payload, workflow_id, run_id)):
                self.initial = (index, _time(payload.get("replayed_started_at")))
        if entry is not None and self.initial[1] is None:
            # The Server's carrier gives ordinary entry its canonical start. Its
            # source must agree with the history's own start kind, and a
            # redrive anchor this history already proves is never replaced.
            expected = "redrive_replayed_started_at" if self._redrive_declared else "run_started_at"
            if entry.source == expected and self._entry_agrees(starts, entry.started_at):
                self.initial = (None, entry.started_at)
        self._pending: tuple[int | None, datetime | None] = self.initial
        self._current: tuple[int | None, datetime | None] = self.initial
        # Whether the pending/current time is still the entry value. An empty
        # group carries it into the next resume without consuming history.
        self._pending_entry = True
        self._current_entry = False
        # What the last resumed segment could read when it yielded. A condition
        # wait that consumes no clock boundary resumes with exactly this value.
        self._yielded: tuple[tuple[int | None, datetime | None], bool] = ((None, None), False)
        # A query or validation rebuild whose task does not attest the entry
        # carrier cannot know what the workflow task's entry read returned.
        self.entry_unattested = False
        self.unattested_entry_read = False
        for index, event in enumerate(events):
            self._index_event(index, event, sequence_claim)

    def _entry_agrees(self, starts: Sequence[int], started_at: datetime) -> bool:
        """An anchor the start event records itself must equal the carrier's."""
        for index in starts:
            payload = self.events[index].get("payload")
            if not isinstance(payload, Mapping) or "replayed_started_at" not in payload:
                continue
            # A present but unreadable anchor is a conflict, not an absence.
            if _time(payload["replayed_started_at"]) != started_at:
                return False
        return True

    def _index_event(
        self, index: int, event: Mapping[str, Any], sequence_claim: Callable[[Mapping[str, Any]], int | None],
    ) -> None:
        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            return
        # Visibility follows the resolver's actual claims, including legacy
        # counters. Authority still requires strict integers on every row.
        if (sequence := sequence_claim(payload)) is not None:
            self._by_sequence.setdefault(sequence, []).append(index)
        call = payload.get("child_call_id")
        if _kind(event) in _CHILD_EVENTS and _identity(call):
            self._child_calls.setdefault(call, []).append(index)
        execution = payload.get("activity_execution_id")
        if _identity(execution):
            self._activity_executions.setdefault(execution, []).append(index)
        timer = payload.get("timer_id")
        if _identity(timer) and _kind(event) in {"TimerScheduled", "TimerFired", "TimerCancelled"}:
            self._timer_ids.setdefault(timer, []).append(index)

    def _start_prefix(self, index: int, payload: Mapping[str, Any]) -> bool:
        if index == 0:
            return True
        if index != 1 or _kind(self.events[0]) != "StartAccepted":
            return False
        accepted = self.events[0].get("payload")
        if not isinstance(accepted, Mapping) or accepted.get("outcome") != "redriven":
            return False
        return all(_identity(payload.get(key)) and accepted.get(key) == payload[key]
                   for key in ("workflow_instance_id", "workflow_run_id", "workflow_command_id"))

    def _redrive_start(self, index: int, payload: Mapping[str, Any], workflow_id: str, run_id: str) -> bool:
        if payload.get("recovery_kind") != "redrive":
            # Ordinary entry needs run.started_at, not history insertion time.
            return False
        keys = ("workflow_instance_id", "workflow_run_id", "workflow_command_id", "continued_from_run_id",
                "workflow_link_id")
        if not all(_identity(payload.get(key)) for key in keys):
            return False
        if payload["workflow_run_id"] == payload["continued_from_run_id"]:
            return False
        if ((workflow_id and payload["workflow_instance_id"] != workflow_id)
            or (run_id and payload["workflow_run_id"] != run_id)):
            return False
        resume_step = payload.get("resume_step_sequence")
        if type(resume_step) is not int or resume_step < 1 or _time(payload.get("replayed_started_at")) is None:
            return False
        if any(type(event.get("sequence")) is not int or event["sequence"] != index + 1
               for index, event in enumerate(self.events)):
            return False
        inserted = _time(_recorded_value(self.events[index]))
        original = _time(payload.get("replayed_started_at"))
        if inserted is None or original is None or original > inserted:
            return False
        self._source_run = payload["continued_from_run_id"]
        self._resume_step = resume_step
        self._redrive_inserted = inserted
        return True

    def resume(self, owner: object, function: Callable[..., _T], *args: Any) -> _T:
        self._current, self._pending = self._pending, (None, None)
        entry, self._pending_entry = self._pending_entry, False
        self._current_entry = entry
        self._yielded = (self._current, entry)
        with execution_scope(owner, self._current[1], entry=entry):
            return function(*args)

    def entry_read_unavailable(self) -> None:
        """Record an entry read that only an unattested rebuild found unavailable."""
        if self.entry_unattested:
            self.unattested_entry_read = True

    def snapshot(self) -> datetime | None:
        # Only this final inspected prefix is proved for a query callback.
        index, time = self._current
        return time if index is not None and index == len(self.events) - 1 else None

    def unavailable(self) -> None:
        self._current = self._pending = (None, None)

    def preserve_boundary(self) -> None:
        """An empty group consumes no new event and retains the proved prefix."""
        self._pending = self._current
        self._pending_entry = self._current_entry

    def keep_condition_prior(self) -> None:
        """A satisfied or non-advancing condition resumes with its yield's value.

        External workers' Servers record ``ConditionWaitSatisfied`` and an
        ordered timeout only when the resuming task completes, after workflow
        code has run. Neither time exists on the first execution, so neither
        is read on replay: the clock keeps what the waiting code last saw,
        including an unavailable value and its entry attestation.
        """
        self._pending, self._pending_entry = self._yielded

    def observe_condition_resolution(self, opening_index: int | None) -> bool:
        """Read a recorded resolution clock on this wait's ``ConditionWaitSatisfied``.

        The Server fixed the instant before the resuming task ran
        (server#1424), and the worker read it there, so replay reads the same
        recorded value. A settlement without the field is legacy history and
        keeps the prior value. Present but unproved evidence makes portable
        time unavailable: a value that is not a canonical v1 object, another
        physical wait, a duplicate opening or settlement, reused evidence, an
        ordered opening without the policy, or an instant before the opening.
        Returns whether this wait's history records any settlement, so a live
        branch never reads a clock another row already decided.
        """
        if opening_index is None or not 0 <= opening_index < len(self.events):
            self.keep_condition_prior()
            return False
        sequence = _condition_sequence(self.events[opening_index])
        if sequence is None:
            self.keep_condition_prior()
            return False
        openings: list[int] = []
        settlements: list[int] = []
        for index, event in enumerate(self.events):
            if not isinstance(event.get("payload"), Mapping) or _condition_sequence(event) != sequence:
                continue
            kind = _kind(event)
            if kind == "ConditionWaitOpened":
                openings.append(index)
            elif kind in ("ConditionWaitSatisfied", "ConditionWaitTimedOut"):
                settlements.append(index)
        clocked = [
            index for index in settlements
            if _kind(self.events[index]) == "ConditionWaitSatisfied"
            and _condition_resolution.CLOCK in self.events[index]["payload"]
        ]
        if not clocked:
            self.keep_condition_prior()
            return bool(settlements)
        self._pending, self._pending_entry = (None, None), False
        if len(openings) != 1 or len(settlements) != 1:
            return True
        opened, settled = self.events[openings[0]], self.events[clocked[-1]]
        opening, resolution = opened["payload"], settled["payload"]
        wait_id = opening.get("condition_wait_id")
        if (not _identity(wait_id) or resolution.get("condition_wait_id") != wait_id
            or not _history_order(opened, settled)
            or any(key in body for body in (opening, resolution) for key in _CONDITION_REUSE_FIELDS)
            or (_ordered_condition(opening) and not _condition_resolution.marked(opening))):
            return True
        opened_at = _time(_recorded_value(opened))
        resolved_at = _condition_resolution.instant(resolution[_condition_resolution.CLOCK])
        if opened_at is not None and resolved_at is not None and resolved_at >= opened_at:
            self._pending = (None, resolved_at)
        return True

    def observe_condition_candidate(self, opening_index: int, resolved_at: datetime | None) -> None:
        """The first execution reads the instant its task offered for this wait.

        The worker confirms the wait, and the Server records this same object
        on ``ConditionWaitSatisfied``. Without a candidate the value is kept.
        A candidate that replay of the recorded object could not prove is
        unavailable here too, so both executions read the same value.
        """
        if resolved_at is None:
            self.keep_condition_prior()
            return
        self._pending, self._pending_entry = (None, None), False
        opened = self.events[opening_index]
        opening = opened.get("payload")
        sequence = _condition_sequence(opened)
        if (not isinstance(opening, Mapping) or sequence is None
                or any(key in opening for key in _CONDITION_REUSE_FIELDS)):
            return
        if sum(
            1 for event in self.events
            if _kind(event) == "ConditionWaitOpened" and _condition_sequence(event) == sequence
        ) != 1:
            return
        opened_at = _time(_recorded_value(opened))
        if opened_at is not None and resolved_at >= opened_at:
            self._pending = (None, resolved_at)

    def observe_condition_timeout(self, wait_id: Any, *, reconstruction: bool) -> None:
        """Use the condition-timeout ``TimerFired`` that ended this physical wait.

        The Server records that fire before the resuming task, so the first
        execution and every replay read the same instant. A Core
        ``ConditionWaitTimedOut`` is accepted only at that same instant;
        another time, like an ordered-input timeout the worker resolved
        itself, keeps the prior value. Unproved evidence is unavailable.
        """
        self._pending, self._pending_entry = (None, None), False
        if not _identity(wait_id):
            return
        rows: dict[str, list[int]] = {}
        for index, event in enumerate(self.events):
            payload = event.get("payload")
            if isinstance(payload, Mapping) and payload.get("condition_wait_id") == wait_id:
                kind = _kind(event)
                if kind not in _CONDITION_ROWS:
                    return
                rows.setdefault(kind, []).append(index)
        opened, scheduled, fired, timed_out = (rows.get(kind, []) for kind in (
            "ConditionWaitOpened", "TimerScheduled", "TimerFired", "ConditionWaitTimedOut"))
        if (len(opened) != 1 or len(scheduled) != 1 or len(fired) != 1 or len(timed_out) > 1
            or any(rows.get(kind) for kind in ("ConditionWaitSatisfied", "ConditionWaitCancelled", "TimerCancelled"))
            or not opened[0] < scheduled[0] < fired[0] or timed_out and timed_out[0] < fired[0]):
            return
        opening = self.events[opened[0]]["payload"]
        sequence = _sequence(opening)
        timer = self.events[scheduled[0]]["payload"].get("timer_id")
        if sequence is None or not _identity(timer):
            return
        for index in (*opened, *scheduled, *fired, *timed_out):
            body = self.events[index]["payload"]
            is_timer = _kind(self.events[index]) in ("TimerScheduled", "TimerFired")
            if (_sequence(body) != sequence or any(key in body for key in _REUSE_FIELDS)
                or any(body.get(field) is not None for field in _SCALAR_GROUP_FIELDS)
                or body.get("parallel_group_path") not in (None, [])
                or body.get("cancellation_scope_id") not in (None, "root")
                or (is_timer and (body.get("timer_kind") != "condition_timeout" or body.get("timer_id") != timer))
                or (not is_timer and "timer_id" in body and body["timer_id"] != timer)):
                return
        if self._redrive_declared and (self._resume_step is None or sequence < self._resume_step):
            return
        if _ordered_condition(opening):
            self.keep_condition_prior()
            return
        time = _time(_recorded_value(self.events[fired[0]]))
        if time is None:
            return
        if timed_out:
            if _time(_recorded_value(self.events[timed_out[0]])) != time:
                self.keep_condition_prior()
                return
        elif reconstruction:
            # Core's query replay needs the explicit resolution; a fire alone
            # grants no callback authority there.
            return
        self._pending = (None, time)

    def observe_selection(self, marker_index: int, terminal_index: int | None, base_sequence: int) -> None:
        """Use the matched decision when it follows its unique winner terminal."""
        self._pending = (None, None)
        if terminal_index is None or terminal_index >= marker_index:
            return
        if self._redrive_declared and (self._resume_step is None or base_sequence < self._resume_step):
            return
        marker = self.events[marker_index]
        payload = marker["payload"]
        if (_kind(marker) != "SelectionResolved" or any(key in payload for key in _REUSE_FIELDS)
            or _kind(self.events[terminal_index]) != payload.get("resolution_event_type")):
            return
        self._pending = (marker_index, _time(_recorded_value(marker)))

    def observe_parallel_group(
        self, members: Sequence[tuple[str, _GroupMember]], failed_member: int | None, *, reconstruction: bool,
    ) -> None:
        self._pending = (None, None)
        # Core's successful query group-send supplies no new time. Body and
        # callback reconstruction cannot borrow an executor-only aggregate.
        if reconstruction or not members:
            return
        _, first = members[0]
        first_path = first[3]
        if not first_path:
            return
        root = first_path[0]
        families = {family for family, _ in members}
        group_kind = next(iter(families)) if len(families) == 1 else "mixed"
        if (root.get("parallel_group_base_sequence") != first[1]
            or root.get("parallel_group_size") != len(members) or root.get("parallel_group_kind") != group_kind):
            return
        boundaries = {
            "activity": (self._activity_group_boundary, "activity_execution_id", "ActivityCompleted"),
            "timer": (self._timer_group_boundary, "timer_id", "TimerFired"),
            "child": (self._child_group_boundary, "child_call_id", "ChildRunCompleted"),
        }
        events: list[tuple[Mapping[str, Any], str]] = []
        identities: set[tuple[str, str]] = set()
        for offset, (family, member) in enumerate(members):
            proof = boundaries.get(family)
            path = member[3]
            expected_root = {**root, "parallel_group_index": offset}
            if (proof is None or not path or not _group_entry_matches(path[0], expected_root)
                or member[1] != first[1] + offset):
                return
            boundary, identity_field, success_kind = proof
            event = boundary(member)
            if event is None:
                return
            identity = family, event["payload"][identity_field]
            if identity in identities:
                return
            identities.add(identity)
            events.append((event, success_kind))
        self._pending = (None, _group_time(events, failed_member))

    def observe_propagated_activity_failure(self, member: _GroupMember, *, reconstruction: bool) -> None:
        """Use only the qualified first-recorded failure of an explicit group."""
        self._pending = (None, None)
        if reconstruction:
            return
        event = self._activity_group_boundary(member)
        if event is None or _kind(event) == "ActivityCompleted":
            return
        time = _group_event_time(event)
        milliseconds = canonical_milliseconds(time) if time is not None else None
        if milliseconds is not None:
            self._pending = (member[0], from_canonical_milliseconds(milliseconds))

    def _activity_group_boundary(self, member: _GroupMember) -> Mapping[str, Any] | None:
        index, sequence, activity_type, path = member
        indices = self._by_sequence.get(sequence, [])
        if index is None or not path or len(indices) not in (2, 3) or indices[-1] != index:
            return None
        kinds = [_kind(self.events[position]) for position in indices]
        if (kinds[0] != "ActivityScheduled" or kinds[-1] not in _ACTIVITY_TERMINALS
            or len(kinds) == 3 and kinds[1] != "ActivityStarted"):
            return None
        event = self.events[index]
        execution = event["payload"].get("activity_execution_id")
        if not _identity(execution) or self._activity_executions.get(execution) != indices:
            return None
        for position in indices:
            body = self.events[position]["payload"]
            if (_sequence(body) != sequence or body.get("activity_execution_id") != execution
                or body.get("activity_type") != activity_type or not _group_payload_matches(body, path)):
                return None
        return event

    def _timer_group_boundary(self, member: _GroupMember) -> Mapping[str, Any] | None:
        index, sequence, delay, path = member
        indices = self._by_sequence.get(sequence, [])
        if (index is None or not path or type(delay) is not int or delay < 0
            or len(indices) != 2 or indices[-1] != index
            or self._redrive_declared and (self._resume_step is None or sequence < self._resume_step)):
            return None
        opening, fired = (self.events[position] for position in indices)
        if _kind(opening) != "TimerScheduled" or _kind(fired) != "TimerFired":
            return None
        identity = opening["payload"].get("timer_id")
        if not _identity(identity) or self._timer_ids.get(identity) != indices:
            return None
        for row in (opening, fired):
            body = row["payload"]
            if (_sequence(body) != sequence or body.get("timer_id") != identity
                or type(body.get("delay_seconds")) is not int or body["delay_seconds"] != delay
                or body.get("timer_kind") is not None or row.get("timer_kind") is not None
                or any(key in body for key in ("condition_wait_id", "signal_wait_id", *_REUSE_FIELDS))
                or not _group_payload_matches(body, path)):
                return None
        return fired

    def observe(self, index: int | None, family: str, sequence: int) -> None:
        self._pending = (None, None)
        if index is None or not 0 <= index < len(self.events) or family not in {"activity", "timer", _CHILD_FAMILY}:
            return
        if any(_sequence(self.events[position]["payload"]) != sequence
               for position in self._by_sequence.get(sequence, [])):
            return
        boundary = (self._child_boundary(index, sequence) if family == _CHILD_FAMILY
                    else self._scalar_boundary(index, family, sequence))
        if not boundary:
            return
        event = self.events[index]
        payload = event["payload"]
        time = (_time(_recorded_value(event)) if family == _CHILD_FAMILY
                else self._scalar_time(event, payload, family, sequence))
        self._pending = (index, time)

    def _scalar_time(
        self, event: Mapping[str, Any], payload: Mapping[str, Any], family: str, sequence: int,
    ) -> datetime | None:
        if self._redrive_declared and self._source_run is None:
            return None
        before_resume = self._resume_step is not None and sequence < self._resume_step
        if _kind(event) in {"ActivityCompleted", "TimerFired"} and (
            before_resume or any(key in payload for key in _REUSE_FIELDS)
        ):
            # The validated resume boundary implies reuse even when both
            # markers are missing. Insertion time cannot replace its source.
            return self._reused_time(payload, family, sequence)
        return _time(_recorded_value(event))

    def _child_group_boundary(self, member: _GroupMember) -> Mapping[str, Any] | None:
        index, sequence, workflow_type, path = member
        if (index is None or not path
            or self._redrive_declared and (self._resume_step is None or sequence < self._resume_step)
            or not self._child_boundary(index, sequence, path)):
            return None
        event = self.events[index]
        return event if event["payload"]["child_workflow_type"] == workflow_type else None

    def _child_boundary(
        self, index: int, sequence: int, path: Sequence[Mapping[str, Any]] | None = None,
    ) -> bool:
        indices = self._by_sequence.get(sequence, [])
        if len(indices) not in (2, 3) or indices[-1] != index:
            return False
        kinds = [_kind(self.events[position]) for position in indices]
        if kinds[0] != "ChildWorkflowScheduled" or kinds[-1] not in _CHILD_TERMINALS:
            return False
        if len(kinds) == 3 and kinds[1] != "ChildRunStarted":
            return False
        payload = self.events[index].get("payload")
        if not isinstance(payload, Mapping) or _sequence(payload) != sequence:
            return False
        if not all(_identity(payload.get(key)) for key in _CHILD_IDENTITIES):
            return False
        if self._child_calls.get(payload["child_call_id"]) != indices:
            return False
        return all(self._child_row(position, sequence, payload, path) for position in indices)

    def _child_row(
        self, index: int, sequence: int, terminal: Mapping[str, Any], path: Sequence[Mapping[str, Any]] | None,
    ) -> bool:
        payload = self.events[index].get("payload")
        if (not isinstance(payload, Mapping) or _sequence(payload) != sequence
            or payload.get("workflow_type", terminal["child_workflow_type"]) != terminal["child_workflow_type"]
            or any(payload.get(key) != terminal[key] for key in _CHILD_IDENTITIES)):
            return False
        if path is not None:
            return _group_payload_matches(payload, path)
        return self._scalar_row(index, _CHILD_FAMILY, "child_call_id", terminal["child_call_id"], _CHILD_EVENTS)

    def _reused_time(self, payload: Mapping[str, Any], family: str, sequence: int) -> datetime | None:
        if (self._source_run is None or payload.get("reused_from_run_id") != self._source_run
            or self._resume_step is None or sequence >= self._resume_step):
            return None
        if family == "activity" and (
            not _identity(payload.get("reused_activity_execution_id"))
            or payload.get("reused_activity_execution_id") == payload.get("activity_execution_id")
        ):
            return None
        original = _time(payload.get("reused_recorded_at"))
        if original is None or self._redrive_inserted is None or original > self._redrive_inserted:
            return None
        return original

    def _scalar_boundary(self, index: int, family: str, sequence: int) -> bool:
        event = self.events[index]
        payload = event.get("payload")
        if not isinstance(payload, Mapping) or _sequence(payload) != sequence:
            return False
        kinds = _ACTIVITY_TERMINALS if family == "activity" else frozenset({"TimerFired"})
        if _kind(event) not in kinds:
            return False
        indices = self._by_sequence.get(sequence, [])
        matching = [position for position in indices if _kind(self.events[position]) in kinds]
        if matching != [index]:
            return False
        resource = "activity_execution_id" if family == "activity" else "timer_id"
        identity = payload.get(resource)
        if not _identity(identity):
            return False
        opening = "ActivityScheduled" if family == "activity" else "TimerScheduled"
        allowed = {opening, *kinds}
        if family == "activity":
            allowed.add("ActivityStarted")
        if any(position > index or not self._scalar_row(position, family, resource, identity, allowed)
               for position in indices):
            return False
        return self._scalar_lifecycle(indices, index, family, opening, payload)

    def _scalar_lifecycle(
        self, indices: Sequence[int], index: int, family: str, opening: str, payload: Mapping[str, Any],
    ) -> bool:
        openings = [position for position in indices if _kind(self.events[position]) == opening]
        starts = [position for position in indices if _kind(self.events[position]) == "ActivityStarted"]
        if len(starts) > 1 or (starts and (not openings or starts[0] < openings[0])):
            return False
        reused = "reused_recorded_at" in payload and self._source_run is not None
        if len(openings) != 1 and not (family == "activity" and reused and indices == [index]):
            return False
        return not openings or openings[0] < index

    def _scalar_row(
        self, index: int, family: str, resource: str, identity: str, allowed: set[str] | frozenset[str],
    ) -> bool:
        row = self.events[index]
        body = row.get("payload")
        if not isinstance(body, Mapping) or _kind(row) not in allowed or body.get(resource) != identity:
            return False
        if (body.get("execution_mode") not in (None, "remote") or body.get("local_activity") is True
            or body.get("parallel_group") is not None or body.get("parallel_group_path") not in (None, [])
            or body.get("selection_group") is not None
            or body.get("cancellation_scope_id") not in (None, "root")):
            return False
        return family != "timer" or (
            body.get("timer_kind") in (None, "sleep", "durable_timer")
            and "condition_wait_id" not in body and "signal_wait_id" not in body
        )
