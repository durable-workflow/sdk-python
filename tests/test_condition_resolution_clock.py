"""The condition wait resolution clock (server#1424, .github#525).

A capable lease marks a root condition wait with ``task_start_v1``. A
signal-resumed task offers the instant the Server fixed when it created the
task, bound to one physical wait. The task that first runs past a satisfied
marked wait confirms it, whatever resumed it and even with no new commands,
and reads the bound instant. The Server records the same object on
``ConditionWaitSatisfied`` (or no clock when none is bound), so replay reads
the same value. An absent clock keeps the prior value, and invalid evidence
makes portable time unavailable. A wait whose continuation already ran in an
earlier task is never confirmed late.
"""

from __future__ import annotations

import asyncio
from copy import deepcopy
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Worker, activity, serializer, workflow
from durable_workflow.client import Client
from durable_workflow.errors import InvalidArgument, ServerError, SignalHandlerFailed
from durable_workflow.workflow import (
    CompleteWorkflow,
    ScheduleActivity,
    WaitCondition,
    WorkflowContext,
    commands_to_server_commands,
    replay,
)
from tests.business_clock_workflows import ResolutionClockProbe, SelectionThenWait, clock_text
from tests.test_durable_selection import _activity_completed, _activity_scheduled, _winner_marker

RUN = "resolution-clock-run"
SCHEMA = "durable-workflow.condition-wait-resolution-clock/v1"
ACTIVITY = "2026-11-01T00:00:01.250000Z"
OPENED = "2026-11-01T00:00:01.300000Z"
CANDIDATE = "2026-11-01T00:00:03.500100Z"
SATISFIED_AT = "2026-11-01T00:00:03.654321Z"
ACTIVITY_TEXT = "2026-11-01T00:00:01.250000+00:00"
CANDIDATE_TEXT = "2026-11-01T00:00:03.500100+00:00"
POLICY = {"condition_wait_resolution_clock_policy": "task_start_v1"}


@workflow.defn(name="tests.condition-resolution-clock-ordered")
class OrderedResolutionClockProbe:
    def __init__(self) -> None:
        self.approved = False

    @workflow.signal("approval")
    def approval(self, accepted: bool) -> None:
        self.approved = accepted

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        satisfied = yield ctx.wait_condition(lambda: self.approved, key="approval", timeout=30)
        return {"satisfied": satisfied, "after": clock_text(ctx)}


def _event(kind: str, at: str | None, **payload: Any) -> dict[str, Any]:
    event: dict[str, Any] = {"event_type": kind, "payload": payload}
    if at is not None:
        event["recorded_at"] = at
    return event


def _clock(resolved_at: str = CANDIDATE) -> dict[str, Any]:
    return {"schema": SCHEMA, "resolved_at": resolved_at}


def _opened(*, marked: bool = True, wait: str = "wait-1", sequence: int = 2, **extra: Any) -> dict[str, Any]:
    return _event("ConditionWaitOpened", OPENED, sequence=sequence, condition_wait_id=wait, condition_key="approval",
                  condition_wait_occurrence_id="python:condition-wait:0", **(POLICY if marked else {}), **extra)


def _signal(outcome: str = "ok") -> dict[str, Any]:
    return _event("SignalReceived", "2026-11-01T00:00:03.500000Z", signal_name="approve", workflow_sequence=2,
                  arguments=serializer.envelope([outcome]), payload_codec="avro")


def _prefix(*, marked: bool = True, outcome: str = "ok") -> list[dict[str, Any]]:
    return [
        _event("WorkflowStarted", "2026-11-01T00:00:00.200000Z"),
        _event("ActivityScheduled", "2026-11-01T00:00:00.300000Z", sequence=1,
               activity_execution_id="clock-activity", activity_type="clock.first"),
        _event("ActivityCompleted", ACTIVITY, sequence=1, activity_execution_id="clock-activity",
               activity_type="clock.first", result=serializer.envelope("done")),
        _opened(marked=marked),
        _signal(outcome),
    ]


_ABSENT = object()


def _satisfied(clock: Any = _ABSENT, *, wait: str = "wait-1", **extra: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {"sequence": 2, "condition_wait_id": wait, "condition_key": "approval",
                               "condition_wait_occurrence_id": "python:condition-wait:0", **extra}
    if clock is not _ABSENT:
        payload["condition_wait_resolution_clock"] = clock
    return _event("ConditionWaitSatisfied", SATISFIED_AT, **payload)


def _echoed(arguments: list[Any]) -> list[dict[str, Any]]:
    return [
        _event("ActivityScheduled", SATISFIED_AT, sequence=3, activity_execution_id="echo", activity_type="clock.echo"),
        _event("ActivityCompleted", "2026-11-01T00:00:04.000000Z", sequence=3, activity_execution_id="echo",
               activity_type="clock.echo", result=serializer.envelope(arguments)),
    ]


def _task(**overrides: Any) -> dict[str, Any]:
    task: dict[str, Any] = {
        "resume_source_kind": "workflow_signal",
        "condition_wait_resolution_clock_authoring": True,
        "condition_wait_resolution_clock": _clock(),
        "condition_wait_resolution_clock_wait_id": "wait-1",
    }
    task.update(overrides)
    return {key: value for key, value in task.items() if value is not None}


def _numbered(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A Server history numbers every row; the clock's order check needs it."""
    numbered = deepcopy(events)
    for index, event in enumerate(numbered, 1):
        event.setdefault("sequence", index)
    return numbered


def _replay(events: list[dict[str, Any]], task: dict[str, Any] | None = None, *,
            workflow_cls: type = ResolutionClockProbe, **kwargs: Any) -> tuple[list[Any], str | None]:
    outcome = replay(workflow_cls, _numbered(events), [], payload_codec="avro", run_id=RUN,
                     condition_resolution_task=task, **kwargs)
    try:
        return list(outcome.commands), outcome.condition_wait_resolution_clock_wait_id
    finally:
        outcome.close()


def _live(task: dict[str, Any] | None, **kwargs: Any) -> tuple[ScheduleActivity, str | None]:
    commands, confirmation = _replay(_prefix(**kwargs), task)
    assert len(commands) == 1 and isinstance(commands[0], ScheduleActivity), commands
    assert commands[0].activity_type == "clock.echo"
    return commands[0], confirmation


def _recorded(satisfied: dict[str, Any], *, prefix: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    first, _ = _live(None)
    commands, confirmation = _replay((prefix or _prefix()) + [satisfied] + _echoed(first.arguments))
    assert confirmation is None
    assert len(commands) == 1 and isinstance(commands[0], CompleteWorkflow), commands
    return dict(commands[0].result)


# Authoring ------------------------------------------------------------------


def _first_open(task: dict[str, Any] | None) -> dict[str, Any]:
    history = _prefix()[:3]
    commands, _ = _replay(history, task)
    (command,) = commands_to_server_commands(commands, "test")
    assert command["type"] == "open_condition_wait"
    return command


def test_only_a_capable_lease_authors_the_policy_on_a_new_occurrence() -> None:
    assert _first_open(_task())["condition_wait_resolution_clock_policy"] == "task_start_v1"
    assert _first_open(_task())["condition_wait_occurrence_id"] == "python:condition-wait:0"
    assert "condition_wait_resolution_clock_policy" not in _first_open(None)
    assert "condition_wait_resolution_clock_policy" not in _first_open(
        _task(condition_wait_resolution_clock_authoring=False))


def test_a_reopen_keeps_the_occurrences_first_decision_in_both_directions() -> None:
    @workflow.defn(name="tests.condition-resolution-clock-reopen")
    class Reopen:
        def __init__(self) -> None:
            self.notes = 0

        @workflow.signal("approve")
        def approve(self, outcome: str = "ok") -> None:
            self.notes += 1

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.schedule_activity("clock.first", [])
            yield ctx.wait_condition(lambda: self.notes >= 5, key="approval")
            return "done"

    for marked, task in ((True, None), (False, _task())):
        commands, confirmation = _replay(_prefix(marked=marked), task, workflow_cls=Reopen)
        (reopen,) = commands_to_server_commands(commands, "test")
        assert reopen["type"] == "open_condition_wait"
        assert reopen["condition_wait_occurrence_id"] == "python:condition-wait:0"
        assert ("condition_wait_resolution_clock_policy" in reopen) is marked
        assert confirmation is None


def test_scoped_and_grouped_waits_never_carry_the_policy() -> None:
    from durable_workflow import _condition_resolution_clock as clock

    wait = WaitCondition(lambda: True, condition_wait_occurrence_id="python:condition-wait:0")
    wait._resolution_clock = True
    assert clock.authorable(wait)
    assert wait.to_server_command("q")["condition_wait_resolution_clock_policy"] == "task_start_v1"
    for change in ("scope", "group", "occurrence"):
        other = WaitCondition(lambda: True, condition_wait_occurrence_id="python:condition-wait:0")
        other._resolution_clock = True
        if change == "scope":
            other._cancellation_scope_id = "scope-1"
        elif change == "group":
            other._parallel_group_path = [{"parallel_group_id": "parallel-calls:1:2"}]
        else:
            other.condition_wait_occurrence_id = None
        assert not clock.authorable(other)
        assert "condition_wait_resolution_clock_policy" not in other.to_server_command("q")


# First execution ------------------------------------------------------------


def test_a_true_predicate_confirms_the_exact_wait_and_reads_its_candidate() -> None:
    echo, confirmation = _live(_task())
    assert confirmation == "wait-1"
    assert echo.arguments == [ACTIVITY_TEXT, CANDIDATE_TEXT]


@pytest.mark.parametrize("task, confirmed", [
    (_task(condition_wait_resolution_clock=None, condition_wait_resolution_clock_wait_id=None), "wait-1"),
    (_task(condition_wait_resolution_clock_wait_id="other-wait"), "wait-1"),
    (_task(condition_wait_resolution_clock={"schema": SCHEMA, "resolved_at": "2026-11-01T00:00:03Z"}), "wait-1"),
    (_task(resume_source_kind="workflow_update", condition_wait_resolution_clock=None,
           condition_wait_resolution_clock_wait_id=None), "wait-1"),
    (_task(resume_source_kind="timer", condition_wait_resolution_clock=None,
           condition_wait_resolution_clock_wait_id=None), "wait-1"),
    (_task(resume_source_kind=None, condition_wait_resolution_clock=None,
           condition_wait_resolution_clock_wait_id=None), "wait-1"),
    (_task(condition_wait_resolution_clock_authoring=False), None),
    (None, None),
])
def test_without_a_bound_valid_candidate_the_value_is_kept(task: dict[str, Any] | None, confirmed: str | None) -> None:
    echo, confirmation = _live(task)
    assert confirmation == confirmed
    assert echo.arguments == [ACTIVITY_TEXT, ACTIVITY_TEXT]


def test_an_unmarked_wait_is_never_confirmed() -> None:
    echo, confirmation = _live(_task(), marked=False)
    assert confirmation is None
    assert echo.arguments == [ACTIVITY_TEXT, ACTIVITY_TEXT]


def test_a_candidate_older_than_the_opening_is_unavailable_as_replay_would_find_it() -> None:
    echo, confirmation = _live(_task(condition_wait_resolution_clock=_clock("2026-11-01T00:00:01.000000Z")))
    assert confirmation == "wait-1"
    assert echo.arguments == [ACTIVITY_TEXT, None]


def test_a_failing_signal_handler_faults_the_task_without_confirmation() -> None:
    # The signal's first application raised: a task fault at its SignalReceived
    # sequence that leaves the run open, never a workflow failure or a confirmation.
    with pytest.raises(SignalHandlerFailed) as raised:
        _replay(_prefix(outcome="raise"), _task())
    assert (raised.value.reason, raised.value.history_sequence) == ("signal_handler_failed", 5)


def test_a_false_wake_reopens_without_confirmation() -> None:
    @workflow.defn(name="tests.condition-resolution-clock-false-wake")
    class FalseWake:
        @workflow.signal("approve")
        def approve(self, outcome: str = "ok") -> None:
            pass

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.schedule_activity("clock.first", [])
            yield ctx.wait_condition(lambda: False, key="approval")

    commands, confirmation = _replay(_prefix(), _task(), workflow_cls=FalseWake)
    assert confirmation is None
    (reopen,) = commands_to_server_commands(commands, "test")
    assert reopen["type"] == "open_condition_wait"
    assert reopen["condition_wait_resolution_clock_policy"] == "task_start_v1"


def test_code_that_already_ran_past_the_wait_is_not_confirmed_later() -> None:
    # A previous task passed the wait without a confirmation (its value was
    # kept), so a later signal task cannot record a new instant for it.
    first, _ = _live(None)
    history = _prefix() + _echoed(first.arguments)
    commands, confirmation = _replay(history, _task())
    assert confirmation is None
    assert isinstance(commands[-1], CompleteWorkflow)
    assert commands[-1].result["after"] == ACTIVITY_TEXT


def test_work_this_claim_committed_after_confirming_is_its_own_continuation() -> None:
    # A prepared local activity can commit on the claim between replay
    # passes. The pass after it keeps the confirmation and the instant.
    first, _ = _live(_task())
    history = _prefix() + _echoed(first.arguments)
    task = {**_task(), "_condition_wait_resolution_clock_confirmed": "wait-1"}
    commands, confirmation = _replay(history, task)
    assert confirmation == "wait-1"
    assert commands[-1].result["after"] == CANDIDATE_TEXT


@workflow.defn(name="tests.condition-resolution-clock-two-notes")
class TwoNotes:
    def __init__(self) -> None:
        self.notes = 0

    @workflow.signal("approve")
    def approve(self, outcome: str = "ok") -> None:
        self.notes += 1

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        yield ctx.wait_condition(lambda: self.notes >= 2, key="approval")
        return clock_text(ctx)


def test_a_satisfied_opening_with_a_later_duplicate_of_its_occurrence_is_not_confirmed() -> None:
    # The first signal leaves the predicate false and the wait reopens; the
    # second satisfies that reopen. A duplicate opening of the same occurrence
    # recorded after it is the wait the Server holds open, so the satisfied
    # opening is not confirmed.
    second_signal = _signal()
    second_signal["payload"]["workflow_sequence"] = 3
    second_signal["recorded_at"] = "2026-11-01T00:00:03.700000Z"
    reopen = _opened(wait="wait-2", sequence=3)
    reopen["recorded_at"] = "2026-11-01T00:00:03.600000Z"
    history = _prefix() + [reopen, second_signal]
    task = _task(condition_wait_resolution_clock_wait_id="wait-2",
                 condition_wait_resolution_clock=_clock("2026-11-01T00:00:03.750000Z"))
    commands, confirmation = _replay(history, task, workflow_cls=TwoNotes)
    assert confirmation == "wait-2"
    assert commands == [CompleteWorkflow(result="2026-11-01T00:00:03.750000+00:00")]

    duplicate = _opened(wait="wait-3", sequence=4)
    duplicate["recorded_at"] = "2026-11-01T00:00:03.800000Z"
    commands, confirmation = _replay(history + [duplicate], task, workflow_cls=TwoNotes)
    assert confirmation is None
    assert commands == [CompleteWorkflow(result=ACTIVITY_TEXT)]


def _selection_prefix() -> list[dict[str, Any]]:
    opened = _opened(sequence=3)
    signal = _signal()
    signal["payload"]["workflow_sequence"] = 3
    return [
        _event("WorkflowStarted", "2026-11-01T00:00:00.200000Z"),
        _activity_scheduled(0, "slow"), _activity_scheduled(1, "fast"),
        {**_activity_completed(1, "fast", "fast-value"), "recorded_at": ACTIVITY},
        {**_winner_marker(), "recorded_at": ACTIVITY},
        opened, signal,
    ]


def test_a_task_with_no_new_commands_still_confirms() -> None:
    # The continuation only awaits the outstanding loser: nothing new to send.
    commands, confirmation = _replay(_selection_prefix(), _task(), workflow_cls=SelectionThenWait)
    assert commands == []
    assert confirmation == "wait-1"


def test_a_non_signal_task_confirms_and_an_earlier_authored_result_is_not_continuation() -> None:
    # The loser was authored before the wait. Its result arriving afterwards
    # resumes the run (an activity task, no bound candidate): this task is the
    # first to run past the wait, so it confirms and keeps the prior value.
    history = _selection_prefix() + [
        {**_activity_completed(0, "slow", "slow-value"), "recorded_at": "2026-11-01T00:00:05.000000Z"},
    ]
    task = _task(resume_source_kind="activity", condition_wait_resolution_clock=None,
                 condition_wait_resolution_clock_wait_id=None)
    commands, confirmation = _replay(history, task, workflow_cls=SelectionThenWait)
    assert confirmation == "wait-1"
    assert commands == [CompleteWorkflow(result={"after": ACTIVITY_TEXT, "slow": "slow-value"})]


# Replay ---------------------------------------------------------------------


def test_first_execution_and_replay_read_the_same_recorded_instant() -> None:
    first, _ = _live(_task())
    history = _prefix() + [_satisfied(_clock())] + _echoed(first.arguments)
    commands, confirmation = _replay(history)
    assert confirmation is None
    assert isinstance(commands[-1], CompleteWorkflow)
    assert commands[-1].result == {"before": ACTIVITY_TEXT, "after": CANDIDATE_TEXT, "repeated": True}
    assert [commands[-1].result["before"], commands[-1].result["after"]] == first.arguments


def test_an_absent_clock_keeps_the_prior_value() -> None:
    assert _recorded(_satisfied())["after"] == ACTIVITY_TEXT


def test_a_recorded_clock_needs_no_policy_on_the_opening() -> None:
    # An embedded import records the clock without a marked opening.
    assert _recorded(_satisfied(_clock()), prefix=_prefix(marked=False))["after"] == CANDIDATE_TEXT


@pytest.mark.parametrize("variant", [
    "null", "string", "list", "unknown-version", "missing-instant", "second-precision", "offset",
    "extra-digit", "millisecond-precision", "unpadded-day", "unpadded-hour", "predates-opening", "other-wait",
    "duplicate-opening", "reused-opening", "reused-settlement", "ordered-unmarked-opening", "duplicate-settlement",
    "settlement-sequence-before-opening", "missing-history-sequence",
])
def test_invalid_clock_evidence_makes_portable_time_unavailable(variant: str) -> None:
    prefix = _prefix()
    clock: Any = _clock()
    extra: dict[str, Any] = {}
    wait = "wait-1"
    trailing: list[dict[str, Any]] = []
    if variant == "null":
        clock = None
    elif variant == "string":
        clock = CANDIDATE
    elif variant == "list":
        clock = [SCHEMA, CANDIDATE]
    elif variant == "unknown-version":
        clock = {"schema": "durable-workflow.condition-wait-resolution-clock/v2", "resolved_at": CANDIDATE}
    elif variant == "missing-instant":
        clock = {"schema": SCHEMA}
    elif variant == "second-precision":
        clock = _clock("2026-11-01T00:00:03Z")
    elif variant == "offset":
        clock = _clock("2026-11-01T01:00:03.500100+01:00")
    elif variant == "extra-digit":
        clock = _clock("2026-11-01T00:00:03.5001000Z")
    elif variant == "millisecond-precision":
        clock = _clock("2026-11-01T00:00:03.123Z")
    elif variant == "unpadded-day":
        clock = _clock("2026-11-1T00:00:03.500100Z")
    elif variant == "unpadded-hour":
        clock = _clock("2026-11-01T0:00:03.500100Z")
    elif variant == "predates-opening":
        clock = _clock("2026-11-01T00:00:01.000000Z")
    elif variant == "other-wait":
        wait = "other-wait"
    elif variant == "duplicate-opening":
        prefix.insert(4, deepcopy(prefix[3]))
    elif variant == "reused-opening":
        prefix[3]["payload"]["reused_from_run_id"] = "prior-run"
    elif variant == "reused-settlement":
        extra["reused_recorded_at"] = SATISFIED_AT
    elif variant == "ordered-unmarked-opening":
        prefix = _prefix(marked=False)
        prefix[3]["payload"]["condition_wait_input_order"] = "durable_receipt_order"
    elif variant == "duplicate-settlement":
        trailing.append(_event("ConditionWaitTimedOut", SATISFIED_AT, sequence=2, condition_wait_id="wait-1"))
    from durable_workflow.replay_clock import BusinessReplayClock

    events = _numbered(prefix + [_satisfied(clock, wait=wait, **extra)] + trailing)
    if variant == "settlement-sequence-before-opening":
        events[len(prefix)]["sequence"] = 3
    elif variant == "missing-history-sequence":
        del events[len(prefix)]["sequence"]
    replay_clock = BusinessReplayClock(events, "", RUN, sequence_claim=lambda payload: payload.get("sequence"))
    marker = object()
    replay_clock._yielded = ((2, marker), False)  # type: ignore[assignment]
    assert replay_clock.observe_condition_resolution(3) is True
    assert replay_clock._pending == (None, None)
    # Removing the field restores the legacy rule.
    del events[len(prefix)]["payload"]["condition_wait_resolution_clock"]
    replay_clock.observe_condition_resolution(3)
    assert replay_clock._pending == (2, marker)


def test_invalid_clock_evidence_through_replay_is_unavailable_after_the_wait() -> None:
    result = _recorded(_satisfied(_clock("2026-11-01T00:00:01.000000Z")))
    assert result["before"] == ACTIVITY_TEXT and result["after"] is None
    assert _recorded(_satisfied(None))["after"] is None


# Ordered input --------------------------------------------------------------


def _ordered_history(*, marked: bool) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    start = replay(OrderedResolutionClockProbe, [
        {"sequence": 1, "event_type": "WorkflowStarted", "recorded_at": "2026-11-01T00:00:00.200000Z",
         "payload": {}},
        {"sequence": 2, "event_type": "ActivityScheduled", "recorded_at": "2026-11-01T00:00:00.300000Z",
         "payload": {"sequence": 1, "activity_execution_id": "a", "activity_type": "clock.first"}},
        {"sequence": 3, "event_type": "ActivityCompleted", "recorded_at": ACTIVITY,
         "payload": {"sequence": 1, "activity_execution_id": "a", "activity_type": "clock.first",
                     "result": serializer.envelope("done")}},
    ], [], payload_codec="avro", allow_ordered_condition_inputs=True, author_ordered_condition_inputs=True,
        condition_resolution_task=_task() if marked else None)
    (opened,) = commands_to_server_commands(start.commands, "test")
    start.close()
    assert opened.pop("type") == "open_condition_wait"
    assert opened["condition_wait_input_order"] == "durable_receipt_order"
    assert ("condition_wait_resolution_clock_policy" in opened) is marked
    opened.update(sequence=2, condition_wait_id="wait-1")
    timer = {**opened, "timer_id": "t", "timer_kind": "condition_timeout", "delay_seconds": 30}
    history = [
        {"sequence": 1, "event_type": "WorkflowStarted", "recorded_at": "2026-11-01T00:00:00.200000Z",
         "payload": {}},
        {"sequence": 2, "event_type": "ActivityScheduled", "recorded_at": "2026-11-01T00:00:00.300000Z",
         "payload": {"sequence": 1, "activity_execution_id": "a", "activity_type": "clock.first"}},
        {"sequence": 3, "event_type": "ActivityCompleted", "recorded_at": ACTIVITY,
         "payload": {"sequence": 1, "activity_execution_id": "a", "activity_type": "clock.first",
                     "result": serializer.envelope("done")}},
        {"sequence": 4, "event_type": "ConditionWaitOpened", "recorded_at": OPENED, "payload": opened},
        {"sequence": 5, "event_type": "TimerScheduled", "recorded_at": OPENED, "payload": timer},
        {"sequence": 6, "event_type": "SignalReceived", "recorded_at": "2026-11-01T00:00:03.400000Z",
         "payload": {"workflow_command_id": "approve", "signal_name": "approval",
                     "arguments": serializer.envelope([True])}},
        {"sequence": 7, "event_type": "SignalApplied", "recorded_at": "2026-11-01T00:00:03.450000Z",
         "payload": {"workflow_command_id": "approve", "signal_name": "approval"}},
    ]
    return history, opened


def test_a_marked_ordered_wait_reads_its_candidate_on_its_positive_resolution() -> None:
    history, opened = _ordered_history(marked=True)
    task = _task(resume_source_kind="condition_input")
    outcome = replay(OrderedResolutionClockProbe, deepcopy(history), [], payload_codec="avro",
                     allow_ordered_condition_inputs=True, pending_condition_input=(None,),
                     condition_resolution_task=task)
    commands = commands_to_server_commands(outcome.commands, "test")
    assert commands[0] == {"type": "resolve_condition_wait", "condition_wait_id": "wait-1", "satisfied": True,
                           "input_receipt_sequence": 6}
    # The explicit resolution is the decision; no completion field is needed.
    assert outcome.condition_wait_resolution_clock_wait_id is None
    first = outcome.commands[-1]
    outcome.close()
    assert isinstance(first, CompleteWorkflow)
    assert first.result == {"satisfied": True, "after": CANDIDATE_TEXT}

    history.append({"sequence": 8, "event_type": "ConditionWaitSatisfied", "recorded_at": SATISFIED_AT,
                    "payload": {**opened, "input_receipt_sequence": 6, "condition_wait_resolution_clock": _clock()}})
    recorded = replay(OrderedResolutionClockProbe, deepcopy(history), [], payload_codec="avro")
    assert recorded.commands[-1].result == first.result
    recorded.close()


def test_an_unmarked_ordered_wait_keeps_the_value_and_rejects_a_recorded_clock() -> None:
    history, opened = _ordered_history(marked=False)
    outcome = replay(OrderedResolutionClockProbe, deepcopy(history), [], payload_codec="avro",
                     allow_ordered_condition_inputs=True, pending_condition_input=(None,),
                     condition_resolution_task=_task(resume_source_kind="condition_input"))
    assert outcome.commands[-1].result == {"satisfied": True, "after": ACTIVITY_TEXT}
    outcome.close()
    history.append({"sequence": 8, "event_type": "ConditionWaitSatisfied", "recorded_at": SATISFIED_AT,
                    "payload": {**opened, "input_receipt_sequence": 6, "condition_wait_resolution_clock": _clock()}})
    recorded = replay(OrderedResolutionClockProbe, deepcopy(history), [], payload_codec="avro")
    assert recorded.commands[-1].result == {"satisfied": True, "after": None}
    recorded.close()


# Worker ---------------------------------------------------------------------


def test_the_worker_registers_the_capability_and_sends_the_confirmation() -> None:
    from tests.test_worker import compatible_cluster_info

    async def run() -> tuple[list[str], dict[str, Any], dict[str, Any]]:
        client = AsyncMock(spec=Client)
        client.get_cluster_info.return_value = compatible_cluster_info()
        client.register_worker.return_value = {"registered": True}
        worker = Worker(client, task_queue="clock", workflows=[ResolutionClockProbe], worker_id="w-clock")
        await worker._register()
        capabilities = client.register_worker.call_args.kwargs["capabilities"]
        task = {"task_id": "task-1", "workflow_type": "tests.condition-resolution-clock",
                "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": RUN,
                "history_events": _prefix(), "arguments": serializer.envelope([]), "payload_codec": "avro",
                **_task()}
        await worker._run_workflow_task(task)
        confirmed = client.complete_workflow_task.call_args.kwargs
        client.complete_workflow_task.reset_mock()
        # A replacement worker on a lease without the candidate keeps the value.
        replacement = Worker(client, task_queue="clock", workflows=[ResolutionClockProbe], worker_id="w-other")
        await replacement._run_workflow_task({**task, "task_id": "task-2",
                                              "condition_wait_resolution_clock_authoring": None,
                                              "condition_wait_resolution_clock": None,
                                              "condition_wait_resolution_clock_wait_id": None})
        unconfirmed = client.complete_workflow_task.call_args.kwargs
        return capabilities, confirmed, unconfirmed

    capabilities, confirmed, unconfirmed = asyncio.run(run())
    assert "condition_wait_resolution_clock" in capabilities
    assert confirmed["condition_wait_resolution_clock_wait_id"] == "wait-1"
    (echo,) = confirmed["commands"]
    assert serializer.decode_envelope(echo["arguments"]) == [ACTIVITY_TEXT, CANDIDATE_TEXT]
    assert "condition_wait_resolution_clock_wait_id" not in unconfirmed
    (echo,) = unconfirmed["commands"]
    assert serializer.decode_envelope(echo["arguments"]) == [ACTIVITY_TEXT, ACTIVITY_TEXT]


def test_the_client_sends_the_confirmation_only_when_present() -> None:
    async def run() -> list[tuple[str, dict[str, Any]]]:
        client = Client("http://server.test", token="t")
        sent: list[tuple[str, dict[str, Any]]] = []

        async def request(method: str, path: str, **kwargs: Any) -> dict[str, Any]:
            sent.append((path, kwargs["json"]))
            return {}

        client._request = request  # type: ignore[method-assign]
        command = {"type": "complete_workflow"}
        for commands, wait_id in (([command], "wait-1"), ([command], None), ([], "wait-1"), ([], None)):
            await client.complete_workflow_task(task_id="t", lease_owner="w", workflow_task_attempt=1,
                                                commands=commands, condition_wait_resolution_clock_wait_id=wait_id)
        await client.aclose()
        return sent

    confirmed, plain, empty_confirmed, empty = asyncio.run(run())
    assert confirmed[0].endswith("/complete") and confirmed[1]["condition_wait_resolution_clock_wait_id"] == "wait-1"
    assert "condition_wait_resolution_clock_wait_id" not in plain[1]
    # A confirmation is never dropped: with no commands it is still a completion.
    assert empty_confirmed[0] == "/worker/workflow-tasks/t/complete"
    assert empty_confirmed[1]["commands"] == []
    assert empty_confirmed[1]["condition_wait_resolution_clock_wait_id"] == "wait-1"
    # Without one, no commands is still the waiting-for-history report.
    assert empty[0] == "/worker/workflow-tasks/t/fail"
    assert empty[1]["failure"]["type"] == "WorkflowTaskWaitingForHistory"


def test_the_worker_confirms_a_task_with_no_new_commands() -> None:
    async def run() -> dict[str, Any]:
        client = AsyncMock(spec=Client)
        worker = Worker(client, task_queue="clock", workflows=[SelectionThenWait], worker_id="w-empty")
        await worker._run_workflow_task({
            "task_id": "task-empty", "workflow_type": "tests.condition-resolution-clock-selection",
            "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": RUN,
            "history_events": _numbered(_selection_prefix()), "arguments": serializer.envelope([]),
            "payload_codec": "avro", **_task(),
        })
        client.fail_workflow_task.assert_not_awaited()
        client.complete_workflow_task.assert_awaited_once()
        return dict(client.complete_workflow_task.call_args.kwargs)

    completion = asyncio.run(run())
    assert completion["commands"] == []
    assert completion["condition_wait_resolution_clock_wait_id"] == "wait-1"
    # The real client sends it as a completion, never as waiting-for-history.
    from tests.test_replay_regression_corpus import _workflow_task_completion_wire

    assert asyncio.run(_workflow_task_completion_wire(completion)) == {
        "type": "workflow_task_completion", "route": "complete", "condition_wait_resolution_clock_wait_id": "wait-1",
    }


def test_a_server_that_refuses_a_bare_confirmation_does_not_stop_the_worker() -> None:
    # Native before server#1424 rule 6 answers 422 validation_failed with
    # errors.commands; the worker reports waiting for history and carries on.
    from durable_workflow.errors import InvalidArgument

    async def run() -> AsyncMock:
        client = AsyncMock(spec=Client)
        client.complete_workflow_task.side_effect = InvalidArgument(
            "The commands field is required.", {"commands": ["The commands field is required."]},
        )
        worker = Worker(client, task_queue="clock", workflows=[SelectionThenWait], worker_id="w-old-native")
        result = await worker._run_workflow_task({
            "task_id": "task-refused", "workflow_type": "tests.condition-resolution-clock-selection",
            "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": RUN,
            "history_events": _numbered(_selection_prefix()), "arguments": serializer.envelope([]),
            "payload_codec": "avro", **_task(),
        })
        assert result is None
        return client

    client = asyncio.run(run())
    client.complete_workflow_task.assert_awaited_once()
    client.fail_workflow_task.assert_awaited_once()
    assert client.fail_workflow_task.call_args.kwargs["failure_type"] == "WorkflowTaskWaitingForHistory"


# Engine refusals ------------------------------------------------------------


_REFUSALS = [
    ServerError(409, {"reason": "condition_wait_resolution_clock_confirmation_required"}),
    ServerError(409, {"reason": "condition_wait_resolution_clock_wait_mismatch"}),
    ServerError(409, {"reason": "condition_wait_resolution_clock_authoring_required"}),
    ServerError(409, {"reason": "condition_wait_resolution_clock_requires_completion"}),
    InvalidArgument("invalid_condition_wait_resolution_clock_confirmation",
                    {"condition_wait_resolution_clock_wait_id": ["invalid"]}),
]


@pytest.mark.parametrize("refusal", _REFUSALS, ids=lambda error: getattr(error, "body", {}).get("reason", "422")
                         if isinstance(error, ServerError) else "invalid_confirmation")
def test_a_refused_task_is_left_to_its_lease_unreported_and_the_worker_keeps_polling(
    refusal: Exception, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from durable_workflow import worker as worker_module

    async def run() -> AsyncMock:
        client = AsyncMock(spec=Client)
        worker = Worker(client, task_queue="clock", workflows=[ResolutionClockProbe], worker_id="w-refused")
        marked = {"task_id": "refused", "workflow_type": "tests.condition-resolution-clock",
                  "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": RUN,
                  "history_events": _numbered(_prefix()), "arguments": serializer.envelope([]),
                  "payload_codec": "avro", **_task()}
        later = {**marked, "task_id": "later", "run_id": "other-run"}
        responses: list[Any] = [
            ServerError(409, {"reason": "condition_wait_resolution_clock_worker_required"}), marked, later,
        ]
        finished = asyncio.Event()

        async def poll(**_: Any) -> Any:
            if responses:
                response = responses.pop(0)
                if isinstance(response, Exception):
                    raise response
                return response
            await finished.wait()
            worker._stop.set()
            return None

        async def complete(**kwargs: Any) -> dict[str, Any]:
            if kwargs["task_id"] == "refused":
                raise refusal
            finished.set()
            return {}

        async def no_sleep(_: float) -> None:
            return None

        client.poll_workflow_task.side_effect = poll
        client.complete_workflow_task.side_effect = complete
        monkeypatch.setattr(worker_module.asyncio, "sleep", no_sleep)
        await asyncio.wait_for(worker._poll_workflow_tasks(), timeout=5)
        await asyncio.gather(*worker._in_flight)
        return client

    client = asyncio.run(run())
    # The two tasks run concurrently, so only the set of completions is fixed.
    completed = sorted(call.kwargs["task_id"] for call in client.complete_workflow_task.await_args_list)
    assert completed == ["later", "refused"]
    # Native treats any failure report as a replay failure that blocks the run
    # until repair. A refused claim is abandoned to its lease instead: nothing
    # is reported, the Server delivers the task again, and polling continues.
    client.fail_workflow_task.assert_not_awaited()


@activity.defn(name="tests.condition-resolution-clock.local")
def local_echo(value: str | None) -> str | None:
    return value


@workflow.defn(name="tests.condition-resolution-clock-local")
class LocalAfterWait:
    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self, outcome: str = "ok") -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        return (yield ctx.local_activity("tests.condition-resolution-clock.local", [clock_text(ctx)]))


def test_a_refused_local_preparation_runs_inline_and_completes_with_the_confirmation() -> None:
    # Core prepares no local activity on a signal task with an open marked
    # wait; the worker sends the local work and the confirmation together.
    async def run() -> AsyncMock:
        client = AsyncMock(spec=Client)
        client.prepared_local_activity_operation.side_effect = ServerError(
            409, {"reason": "condition_wait_resolution_clock_requires_completion"},
        )
        worker = Worker(client, task_queue="clock", workflows=[LocalAfterWait], activities=[local_echo],
                        worker_id="w-local")
        worker._prepared_local_activities_supported = True
        client.heartbeat_workflow_task.return_value = {
            "task_id": "task-local", "lease_owner": "w-local", "workflow_task_attempt": 1, "renewed": True,
        }
        await worker._run_workflow_task({
            "task_id": "task-local", "workflow_type": "tests.condition-resolution-clock-local",
            "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": RUN,
            "history_events": _numbered(_prefix()), "arguments": serializer.envelope([]),
            "payload_codec": "avro", **_task(),
        })
        return client

    client = asyncio.run(run())
    client.prepared_local_activity_operation.assert_awaited_once()
    client.fail_workflow_task.assert_not_awaited()
    completion = client.complete_workflow_task.call_args.kwargs
    assert completion["condition_wait_resolution_clock_wait_id"] == "wait-1"
    assert [command["type"] for command in completion["commands"]] == ["record_local_activity", "complete_workflow"]
    assert serializer.decode_envelope(completion["commands"][-1]["result"]) == CANDIDATE_TEXT


def test_a_refusal_from_claim_work_is_abandoned_not_reported_as_a_replay_failure() -> None:
    # A refusal raised while the claim does retained work (here a prepared
    # local activity that is not the requires-completion case) is never sent
    # as a workflow-task failure either.
    from durable_workflow.worker import _resolution_clock_refusal

    async def run() -> AsyncMock:
        client = AsyncMock(spec=Client)
        client.prepared_local_activity_operation.side_effect = ServerError(
            409, {"reason": "condition_wait_resolution_clock_wait_mismatch"},
        )
        worker = Worker(client, task_queue="clock", workflows=[LocalAfterWait], activities=[local_echo],
                        worker_id="w-claim-work")
        worker._prepared_local_activities_supported = True
        assert await worker._run_workflow_task({
            "task_id": "task-claim-work", "workflow_type": "tests.condition-resolution-clock-local",
            "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": RUN,
            "history_events": _numbered(_prefix()), "arguments": serializer.envelope([]),
            "payload_codec": "avro", **_task(),
        }) is None
        return client

    client = asyncio.run(run())
    client.fail_workflow_task.assert_not_awaited()
    client.complete_workflow_task.assert_not_awaited()
    chained = RuntimeError("wrapped")
    chained.__cause__ = ServerError(409, {"reason": "condition_wait_resolution_clock_authoring_required"})
    assert _resolution_clock_refusal(chained)
    assert not _resolution_clock_refusal(ServerError(409, {"reason": "task_not_leased"}))
    assert not _resolution_clock_refusal(InvalidArgument("bad", {"commands": ["required"]}))


@workflow.defn(name="tests.condition-resolution-clock-scope")
class ScopeAfterWait:
    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self, outcome: str = "ok") -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        return (yield from ctx.cancellation_scope(lambda: "scoped"))


def _scope_worker(refusal: Exception) -> tuple[AsyncMock, Worker]:
    client = AsyncMock(spec=Client)
    client.open_cancellation_scope_on_claim.side_effect = refusal
    worker = Worker(client, task_queue="clock", workflows=[ScopeAfterWait], worker_id="w-scope")
    worker._allow_cancellation_scope_authoring = True
    worker._cooperative_cancellation_supported = True
    return client, worker


def _scope_task(**overrides: Any) -> dict[str, Any]:
    return {"task_id": "task-scope", "workflow_type": "tests.condition-resolution-clock-scope",
            "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": RUN,
            "history_events": _numbered(_prefix()), "arguments": serializer.envelope([]),
            "payload_codec": "avro", **_task(**overrides)}


@pytest.mark.parametrize("reason", [
    "condition_wait_resolution_clock_wait_mismatch", "condition_wait_resolution_clock_authoring_required",
])
def test_a_scope_opening_refused_by_the_clock_fence_is_abandoned_not_reported(reason: str) -> None:
    # The refusal escapes _replay_workflow_claim from retained claim work, not
    # from a local activity, so only the replay-failure guard can catch it.
    client, worker = _scope_worker(ServerError(409, {"reason": reason}))
    assert asyncio.run(worker._run_workflow_task(_scope_task())) is None
    client.open_cancellation_scope_on_claim.assert_awaited_once()
    client.fail_workflow_task.assert_not_awaited()
    client.complete_workflow_task.assert_not_awaited()


def test_a_scope_opening_that_requires_completion_sends_the_confirmation_alone() -> None:
    client, worker = _scope_worker(
        ServerError(409, {"reason": "condition_wait_resolution_clock_requires_completion"}),
    )
    asyncio.run(worker._run_workflow_task(_scope_task()))
    client.fail_workflow_task.assert_not_awaited()
    completion = client.complete_workflow_task.call_args.kwargs
    assert completion["commands"] == []
    assert completion["condition_wait_resolution_clock_wait_id"] == "wait-1"
