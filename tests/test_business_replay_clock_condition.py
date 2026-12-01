"""Condition waits and the business replay clock (.github#215, decision of 2026-12-01).

An external worker's Server writes ``ConditionWaitSatisfied`` (and an ordered
``ConditionWaitTimedOut``) when the resuming workflow task completes, after the
code that follows the wait has run. A satisfied wait therefore keeps the value
the waiting code last saw, on the first execution and on every replay. A
condition timeout reads the ``TimerFired`` the Server recorded before the task.
"""

from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.workflow import CompleteWorkflow, WaitCondition, WorkflowContext, replay
from tests.business_clock_workflows import ConditionBusinessClockWorkflow, clock_text

RUN = "condition-clock-run"
START = "2026-11-01T00:00:00.123456Z"
ACTIVITY = "2026-11-01T00:00:01.250000Z"
SATISFIED = "2026-11-01T00:00:03.654321Z"
FIRED = "2026-11-01T00:00:08.812345Z"
ACTIVITY_TEXT = "2026-11-01T00:00:01.250000+00:00"
FIRED_TEXT = "2026-11-01T00:00:08.812345+00:00"
ENTRY_TEXT = "2026-11-01T00:00:00.123456+00:00"


def _event(kind: str, at: str | None, **payload: Any) -> dict[str, Any]:
    event: dict[str, Any] = {"event_type": kind, "payload": payload}
    if at is not None:
        event["recorded_at"] = at
    return event


def _carrier() -> dict[str, Any]:
    return {"schema": "durable-workflow.worker-replay-clock/v1", "workflow_run_id": RUN,
            "started_at": START, "source": "run_started_at"}


def _opened(wait: str, sequence: int, key: str, ordinal: int, at: str, **extra: Any) -> dict[str, Any]:
    return _event("ConditionWaitOpened", at, sequence=sequence, condition_wait_id=wait, condition_key=key,
                  condition_wait_occurrence_id=f"python:condition-wait:{ordinal}", **extra)


def _timer(kind: str, at: str, wait: str = "wait-2", **extra: Any) -> dict[str, Any]:
    return _event(kind, at, sequence=3, condition_wait_id=wait, timer_id="timeout-2",
                  timer_kind="condition_timeout", delay_seconds=5, **extra)


def _prefix() -> list[dict[str, Any]]:
    return [
        _event("WorkflowStarted", "2026-11-01T00:00:00.200000Z"),
        _event("ActivityScheduled", "2026-11-01T00:00:00.300000Z", sequence=1,
               activity_execution_id="clock-activity", activity_type="clock.first"),
        _event("ActivityCompleted", ACTIVITY, sequence=1, activity_execution_id="clock-activity",
               activity_type="clock.first", result=serializer.envelope("done")),
        _opened("wait-1", 2, "approval", 0, "2026-11-01T00:00:01.300000Z"),
        _event("SignalReceived", "2026-11-01T00:00:03.500000Z", signal_name="approve", workflow_sequence=2,
               value=serializer.envelope([]), payload_codec="avro"),
    ]


def _satisfied() -> dict[str, Any]:
    return _event("ConditionWaitSatisfied", SATISFIED, sequence=2, condition_wait_id="wait-1",
                  condition_key="approval", condition_wait_occurrence_id="python:condition-wait:0")


def _timeout_rows(timed_out: str | None = None) -> list[dict[str, Any]]:
    rows = [
        _opened("wait-2", 3, "deadline", 1, SATISFIED, timeout_seconds=5),
        _timer("TimerScheduled", SATISFIED),
        _timer("TimerFired", FIRED),
    ]
    if timed_out is not None:
        rows.append(_event("ConditionWaitTimedOut", timed_out, sequence=3, condition_wait_id="wait-2",
                           condition_key="deadline", timeout_seconds=5, timer_id="timeout-2",
                           condition_wait_occurrence_id="python:condition-wait:1"))
    return rows


def _run(
    events: list[dict[str, Any]], *, entry: bool = True, workflow_cls: type = ConditionBusinessClockWorkflow,
) -> list[Any]:
    outcome = replay(workflow_cls, deepcopy(events), [], payload_codec="avro", run_id=RUN,
                     replay_clock_entry=_carrier() if entry else None)
    try:
        return list(outcome.commands)
    finally:
        outcome.close()


def _result(events: list[dict[str, Any]], **kwargs: Any) -> dict[str, Any]:
    commands = _run(events, **kwargs)
    assert len(commands) == 1 and isinstance(commands[0], CompleteWorkflow), commands
    return dict(commands[0].result)


def test_live_and_recorded_satisfaction_both_keep_the_value_before_the_wait() -> None:
    # The first execution resolves the wait from the signal; nothing records
    # its time before the following code runs.
    live = _run(_prefix())
    assert isinstance(live[-1], WaitCondition) and live[-1].timeout_seconds == 5
    replayed = _result(_prefix() + [_satisfied()] + _timeout_rows())
    assert replayed["before"] == replayed["after_satisfied"] == ACTIVITY_TEXT
    assert replayed["after_satisfied"] != "2026-11-01T00:00:03.654321+00:00"
    assert replayed["repeated_reads_equal"] is True


@workflow.defn(name="tests.replay.business-clock-condition-probe")
class _FirstReadProbe:
    """Persists the first execution's read in the next command, as live code would."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self) -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        observed = clock_text(ctx)
        yield ctx.schedule_activity("clock.echo", [observed])
        return observed


def test_first_execution_and_replay_read_the_same_value_after_a_satisfied_wait() -> None:
    first = _run(_prefix(), workflow_cls=_FirstReadProbe)
    assert first[-1].activity_type == "clock.echo"
    first_read = first[-1].arguments[0]
    echoed = _prefix() + [_satisfied(),
        _event("ActivityScheduled", SATISFIED, sequence=3, activity_execution_id="echo",
               activity_type="clock.echo"),
        _event("ActivityCompleted", "2026-11-01T00:00:04Z", sequence=3, activity_execution_id="echo",
               activity_type="clock.echo", result=serializer.envelope(first_read))]
    (complete,) = _run(echoed, workflow_cls=_FirstReadProbe)
    assert isinstance(complete, CompleteWorkflow)
    assert complete.result == first_read == ACTIVITY_TEXT


def test_entry_and_unavailable_prior_values_are_kept_as_they_were() -> None:
    @workflow.defn(name="tests.replay.business-clock-condition-entry")
    class EntryWait:
        def __init__(self) -> None:
            self.ready = False

        @workflow.signal("approve")
        def approve(self) -> None:
            self.ready = True

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            before = clock_text(ctx)
            yield ctx.wait_condition(lambda: self.ready, key="approval")
            return [before, clock_text(ctx)]

    events = [
        _event("WorkflowStarted", "2026-11-01T00:00:00.200000Z"),
        _opened("wait-1", 1, "approval", 0, "2026-11-01T00:00:00.300000Z"),
        _event("SignalReceived", "2026-11-01T00:00:03.500000Z", signal_name="approve", workflow_sequence=1,
               value=serializer.envelope([]), payload_codec="avro"),
        _event("ConditionWaitSatisfied", SATISFIED, sequence=1, condition_wait_id="wait-1",
               condition_key="approval", condition_wait_occurrence_id="python:condition-wait:0"),
    ]
    for entry, expected in ((True, ENTRY_TEXT), (False, None)):
        (live,) = _run(events[:3], entry=entry, workflow_cls=EntryWait)
        (recorded,) = _run(events, entry=entry, workflow_cls=EntryWait)
        assert live.result == recorded.result == [expected, expected]


def test_a_condition_timeout_reads_its_timer_fire_on_first_execution_and_replay() -> None:
    first = _result(_prefix() + [_satisfied()] + _timeout_rows())
    assert first["timed_out"] is True and first["after_timeout"] == FIRED_TEXT
    # Core also records the timeout at the fire's instant.
    core = _result(_prefix() + [_satisfied()] + _timeout_rows(timed_out=FIRED))
    assert core == first
    assert first["after_immediate"] == FIRED_TEXT and first["immediate"] is True


def test_a_timeout_recorded_at_another_instant_keeps_the_prior_value() -> None:
    result = _result(_prefix() + [_satisfied()] + _timeout_rows(timed_out="2026-11-01T00:00:08.900000Z"))
    assert result["timed_out"] is True and result["after_timeout"] == ACTIVITY_TEXT


def test_an_ordered_timeout_keeps_the_prior_value_on_first_execution_and_replay() -> None:
    # The fire alone authorizes nothing: the worker resolves an ordered wait
    # itself, and the Server writes that resolution at completion time.
    rows = _timeout_rows()
    rows[0]["payload"].update(condition_wait_input_order="durable_receipt_order", deadline_policy="occurrence")
    replay_ordered = _timeout_rows(timed_out="2026-11-01T00:00:08.990000Z")
    replay_ordered[0]["payload"].update(condition_wait_input_order="durable_receipt_order",
                                        deadline_policy="occurrence")
    from durable_workflow.replay_clock import BusinessReplayClock

    for events in (_prefix() + [_satisfied()] + rows, _prefix() + [_satisfied()] + replay_ordered):
        clock = BusinessReplayClock(events, "", RUN, sequence_claim=lambda payload: payload.get("sequence"))
        clock._yielded = ((None, None), False)
        clock.observe_condition_timeout("wait-2", reconstruction=False)
        assert clock._pending == (None, None)
        marker = object()
        clock._yielded = ((4, marker), False)  # type: ignore[assignment]
        clock.observe_condition_timeout("wait-2", reconstruction=False)
        assert clock._pending == (4, marker)


@pytest.mark.parametrize("mutation", [
    "missing-fire", "duplicate-fire", "foreign-timer", "invalid-time", "grouped", "reused", "fire-before-schedule",
    "satisfied-and-timed-out",
])
def test_unproved_timeout_evidence_is_unavailable(mutation: str) -> None:
    rows = _timeout_rows()
    if mutation == "missing-fire":
        rows[2] = _event("ConditionWaitTimedOut", FIRED, sequence=3, condition_wait_id="wait-2", timeout_seconds=5,
                         condition_key="deadline", condition_wait_occurrence_id="python:condition-wait:1")
    elif mutation == "duplicate-fire":
        rows.append(_timer("TimerFired", FIRED))
    elif mutation == "foreign-timer":
        rows[2]["payload"]["timer_id"] = "other"
    elif mutation == "invalid-time":
        rows[2]["recorded_at"] = "not-a-time"
    elif mutation == "grouped":
        rows[1]["payload"]["parallel_group_id"] = "parallel-calls:3:1"
    elif mutation == "reused":
        rows[2]["payload"]["reused_recorded_at"] = FIRED
    elif mutation == "fire-before-schedule":
        rows[1], rows[2] = rows[2], rows[1]
    else:
        rows.append(_event("ConditionWaitSatisfied", FIRED, sequence=3, condition_wait_id="wait-2"))
    from durable_workflow.replay_clock import BusinessReplayClock

    events = _prefix() + [_satisfied()] + rows
    clock = BusinessReplayClock(events, "", RUN, sequence_claim=lambda payload: payload.get("sequence"))
    clock._yielded = ((4, None), False)
    clock.observe_condition_timeout("wait-2", reconstruction=False)
    assert clock._pending == (None, None)


def test_query_reconstruction_needs_the_explicit_core_resolution() -> None:
    from durable_workflow.replay_clock import BusinessReplayClock

    for timed_out, expected in ((None, None), (FIRED, "2026-11-01T00:00:08.812345+00:00")):
        events = _prefix() + [_satisfied()] + _timeout_rows(timed_out=timed_out)
        clock = BusinessReplayClock(events, "", RUN, sequence_claim=lambda payload: payload.get("sequence"))
        clock.observe_condition_timeout("wait-2", reconstruction=True)
        time = clock._pending[1]
        assert (time.isoformat(timespec="microseconds") if time else None) == expected


def test_reopened_waits_keep_the_prior_value_and_time_out_on_the_final_wait() -> None:
    @workflow.defn(name="tests.replay.business-clock-condition-reopen")
    class Reopen:
        def __init__(self) -> None:
            self.notes = 0

        @workflow.signal("note")
        def note(self) -> None:
            self.notes += 1

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.schedule_activity("clock.first", [])
            ok = yield ctx.wait_condition(lambda: self.notes >= 5, key="deadline", timeout=60)
            return [ok, clock_text(ctx)]

    prefix = _prefix()[:3]
    first = _event("ConditionWaitOpened", "2026-11-01T00:00:01.300000Z", sequence=2, condition_wait_id="w1",
                   condition_key="deadline", timeout_seconds=60, condition_wait_occurrence_id="python:condition-wait:0")
    note = _event("SignalReceived", "2026-11-01T00:00:02Z", signal_name="note", workflow_sequence=2,
                  value=serializer.envelope([]), payload_codec="avro")
    satisfied = _event("ConditionWaitSatisfied", "2026-11-01T00:00:02.100000Z", sequence=2, condition_wait_id="w1",
                       condition_key="deadline", timeout_seconds=60,
                       condition_wait_occurrence_id="python:condition-wait:0")
    second = _event("ConditionWaitOpened", "2026-11-01T00:00:02.100000Z", sequence=3, condition_wait_id="w2",
                    condition_key="deadline", timeout_seconds=59,
                    condition_wait_occurrence_id="python:condition-wait:0")
    scheduled = _event("TimerScheduled", "2026-11-01T00:00:02.100000Z", sequence=3, condition_wait_id="w2",
                       timer_id="t2", timer_kind="condition_timeout", delay_seconds=59)
    fired = _event("TimerFired", "2026-11-01T00:01:01.300000Z", sequence=3, condition_wait_id="w2",
                   timer_id="t2", timer_kind="condition_timeout", delay_seconds=59)
    (complete,) = _run(prefix + [first, note, satisfied, second, scheduled, fired], workflow_cls=Reopen)
    assert complete.result == [False, "2026-11-01T00:01:01.300000+00:00"]
