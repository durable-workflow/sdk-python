"""A selection that is decided when it begins starts nothing (durable-workflow/.github#942)."""

from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow._cooperative_cancellation import CancellationDelivery
from durable_workflow.errors import ActivityFailed, DurableOperationCancelled, WorkflowCancelled
from durable_workflow.workflow import (
    CompleteWorkflow,
    FailWorkflow,
    ScheduleActivity,
    StartChildWorkflow,
    StartTimer,
    WaitCondition,
    WorkflowContext,
    replay,
)
from tests.test_cooperative_cancellation import marker, request

Events = list[dict[str, Any]]


SENT, LEASED = "2026-12-23T00:00:01Z", "2026-12-23T00:00:02Z"


def signal(name: str = "go") -> dict[str, Any]:
    return {"event_type": "SignalReceived", "timestamp": SENT, "payload": {
        "signal_name": name, "arguments": serializer.envelope([], codec=serializer.AVRO_CODEC),
    }}


def activity(sequence: int, value: Any = "done") -> Events:
    return [
        {"event_type": "ActivityScheduled", "payload": {"sequence": sequence, "activity_type": "work"}},
        {"event_type": "ActivityCompleted", "payload": {
            "sequence": sequence, "activity_type": "work",
            "result": serializer.envelope(value, codec=serializer.AVRO_CODEC),
        }},
    ]


class Races:
    def __init__(self) -> None:
        self.go = self.other = False

    @workflow.signal("go")
    def on_go(self) -> None:
        self.go = True

    @workflow.signal("other")
    def on_other(self) -> None:
        self.other = True

    def race(self, ctx: WorkflowContext) -> Any:
        return ctx.select({
            "child": ctx.start_child_workflow("kid", []),
            "other": ctx.wait_condition(lambda: self.other, key="other"),
            "go": ctx.wait_condition(lambda: self.go, key="go"),
        })


@workflow.defn(name="race")
class Race(Races):
    def run(self, ctx: WorkflowContext) -> Any:
        yield ctx.schedule_activity("work", [])
        won = yield self.race(ctx)
        after = yield ctx.schedule_activity("work", [])
        return [won.key, won.index, won.value, won.kind, sorted(won.remaining()), after]


@workflow.defn(name="await-loser")
class AwaitLoser(Races):
    def run(self, ctx: WorkflowContext) -> Any:
        won = yield ctx.select({
            "work": ctx.schedule_activity("work", []), "go": ctx.wait_condition(lambda: self.go, key="go"),
        })
        results = [won.key, (yield won.winner)]
        for _ in range(2):
            try:
                results.append((yield won.handles["work"].await_result()))
            except ActivityFailed:
                results.append("failed")
        return results


@workflow.defn(name="await-waiting-loser")
class AwaitWaitingLoser(Races):
    def run(self, ctx: WorkflowContext) -> Any:
        won = yield self.race(ctx)
        yield ctx.wait_condition(lambda: False, key="later", timeout=1)
        yield won.handles["other"]
        return won.key


@workflow.defn(name="cancel-loser")
class CancelLoser(Races):
    def run(self, ctx: WorkflowContext) -> Any:
        won = yield self.race(ctx)
        yield won.handles["child"].cancel()
        try:
            yield won.handles["child"]
        except DurableOperationCancelled as error:
            return [won.key, error.operation_kind]
        return "not cancelled"


@workflow.defn(name="two-races")
class TwoRaces(Races):
    def run(self, ctx: WorkflowContext) -> Any:
        keys = []
        for ready in (lambda: self.go, lambda: self.other):
            won = yield ctx.select({"timer": ctx.start_timer(30), "ready": ctx.wait_condition(ready, key="ready")})
            keys.append("go" if won.key == "ready" else won.key)
        return keys


@workflow.defn(name="cleanup-after-race")
class CleanupAfterRace(Races):
    def run(self, ctx: WorkflowContext) -> Any:
        try:
            yield ctx.schedule_activity("work", [])
            yield self.race(ctx)
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                won = yield self.race(ctx)
                yield ctx.start_timer(1)
            return won.key


@pytest.mark.parametrize(("signals", "key", "index"), [
    (["go"], "go", 2), (["other"], "other", 1), (["go", "other"], "other", 1),
])
def test_the_first_condition_that_holds_wins_and_nothing_starts(signals: list[str], key: str, index: int) -> None:
    history = [*map(signal, signals), *activity(1)]
    assert [type(command) for command in replay(Race, history, []).commands] == [ScheduleActivity]
    done = replay(Race, history + activity(2, "after"), []).commands
    assert isinstance(done[0], CompleteWorkflow)
    rest = sorted({"child", "other", "go"} - {key})
    assert done[0].result == [key, index, True, "condition", rest, "after"]


def test_every_member_starts_when_no_condition_holds() -> None:
    assert [type(command) for command in replay(Race, activity(1), []).commands] == [
        StartChildWorkflow, WaitCondition, WaitCondition,
    ]


def test_awaiting_a_member_that_was_not_started_starts_it_once() -> None:
    assert [type(command) for command in replay(AwaitLoser, [signal()], []).commands] == [ScheduleActivity]
    done = replay(AwaitLoser, [signal(), *activity(1, "slow")], []).commands[0]
    assert isinstance(done, CompleteWorkflow) and done.result == ["go", True, "slow", "slow"]
    failed = [signal(), activity(1)[0], {"event_type": "ActivityFailed", "payload": {
        "sequence": 1, "activity_type": "work", "message": "no",
    }}]
    done = replay(AwaitLoser, failed, []).commands[0]
    assert isinstance(done, CompleteWorkflow) and done.result == ["go", True, "failed", "failed"]


def test_a_wait_that_starts_later_gets_a_later_id() -> None:
    later = replay(AwaitWaitingLoser, [signal()], []).commands[0]
    assert isinstance(later, WaitCondition) and later.condition_wait_occurrence_id == "python:condition-wait:2"
    payload = {"sequence": 1, "condition_wait_id": "w1", "condition_key": "later",
               "condition_wait_occurrence_id": later.condition_wait_occurrence_id, "timeout_seconds": 1,
               "task": {"id": "t1", "leased_at": LEASED},
               "condition_definition_fingerprint": later.condition_definition_fingerprint}
    loser = replay(AwaitWaitingLoser, [
        signal(), {"event_type": "ConditionWaitOpened", "payload": payload},
        {"event_type": "ConditionWaitTimedOut", "payload": payload},
    ], []).commands[0]
    assert isinstance(loser, WaitCondition) and loser.condition_wait_occurrence_id == "python:condition-wait:3"


def test_cancelling_a_member_that_was_not_started_sends_nothing() -> None:
    commands = replay(CancelLoser, [signal()], []).commands
    assert len(commands) == 1 and isinstance(commands[0], CompleteWorkflow)
    assert commands[0].result == ["go", "child"]


def opened_race(occurrence: int, sequence: int = 1) -> Events:
    group = f"select-calls:{sequence}:2"

    def member(index: int, key: str, kind: str) -> dict[str, Any]:
        path = {
            "parallel_group_id": group, "parallel_group_kind": "mixed", "parallel_group_mode": "select",
            "parallel_group_base_sequence": sequence, "parallel_group_size": 2, "parallel_group_index": index,
            "selection_member_key": key, "selection_member_index": index,
            "selection_member_base_sequence": sequence + index, "selection_member_size": 1,
            "selection_member_kind": kind,
        }
        return {"sequence": sequence + index, "parallel_group_path": [path], **path}

    race = replay(TwoRaces, [signal()] * occurrence, []).commands[1]
    assert isinstance(race, WaitCondition)
    assert race.condition_wait_occurrence_id == f"python:condition-wait:{occurrence}"
    task = {"task": {"id": "t1", "leased_at": LEASED}}
    return [
        {"event_type": "TimerScheduled", "payload": {
            **member(0, "timer", "timer"), **task, "timer_id": "t", "delay_seconds": 30,
        }},
        {"event_type": "ConditionWaitOpened", "payload": {
            **member(1, "ready", "condition"), **task, "condition_wait_id": "w", "condition_key": "ready",
            "condition_wait_occurrence_id": race.condition_wait_occurrence_id,
            "condition_definition_fingerprint": race.condition_definition_fingerprint,
        }},
    ]


TIMER_WON: Events = [
    {"event_type": "TimerFired", "id": "fired", "payload": {**opened_race(0)[0]["payload"]}},
    {"event_type": "SelectionResolved", "id": "won", "payload": {
        "selection_group_id": "select-calls:1:2", "selection_group_base_sequence": 1, "selection_group_size": 2,
        "member_key": "timer", "member_index": 0, "member_base_sequence": 1, "member_size": 1,
        "operation_kind": "timer", "operation_identity": "t", "outcome": "completed",
        "resolution_event_id": "fired", "resolution_event_type": "TimerFired",
    }},
]


def test_a_recorded_race_is_not_taken_for_an_earlier_one_that_recorded_nothing() -> None:
    assert [type(command) for command in replay(TwoRaces, [signal()], []).commands] == [StartTimer, WaitCondition]
    history = [signal(), *opened_race(1)]
    # Nothing has made the open race's condition true, so its wait goes on.
    (condition,) = replay(TwoRaces, history, []).commands
    assert isinstance(condition, WaitCondition) and condition.condition_wait_occurrence_id == "python:condition-wait:1"
    done = replay(TwoRaces, history + TIMER_WON, []).commands[0]
    assert isinstance(done, CompleteWorkflow) and done.result == ["go", "timer"]


def test_a_race_that_an_earlier_release_opened_replays_as_recorded() -> None:
    # Both members opened although the signal was there, and the run waits for the timer.
    history = [signal(), *opened_race(0)]
    assert not any(isinstance(command, StartTimer) for command in replay(TwoRaces, history, []).commands)
    second = replay(TwoRaces, history + TIMER_WON, []).commands
    assert [type(command) for command in second] == [StartTimer, WaitCondition]


def test_a_cancellation_that_is_due_goes_before_a_decided_race() -> None:
    history = [signal(), *activity(1), request()]
    due = replay(CleanupAfterRace, history, [], run_id="run-1")
    assert due.commands == []
    assert due.cancellation_delivery == CancellationDelivery("request-1", 2, "parallel", 3)
    # The race in the cleanup is decided too, and records nothing.
    history.append(marker(2, "parallel", sequence_span=3))
    assert replay(CleanupAfterRace, history, [], run_id="run-1").commands == [StartTimer(1)]
    history.append({"event_type": "TimerFired", "payload": {"sequence": 5}})
    done = replay(CleanupAfterRace, history, [], run_id="run-1").commands[0]
    assert isinstance(done, CompleteWorkflow) and done.result == "go"


def test_a_member_of_an_earlier_selection_cannot_race_again() -> None:
    @workflow.defn(name="tests.raced-twice")
    class RacedTwice:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            first = yield ctx.select([ctx.wait_condition(lambda: True, key="ready"), ctx.start_timer(60)])
            yield ctx.select([first.handles[1], ctx.schedule_activity("charge", [])])

    outcome = replay(RacedTwice, [], [])
    assert isinstance(outcome.commands[-1], FailWorkflow)
    assert "can't be a member again" in outcome.commands[-1].message
