"""A race that is decided when it begins starts nothing else (durable-workflow/.github#942)."""

from __future__ import annotations

from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow._cooperative_cancellation import CancellationDelivery
from durable_workflow.errors import ActivityFailed, DurableOperationCancelled, WorkflowCancelled
from durable_workflow.workflow import (
    CompleteWorkflow,
    FailWorkflow,
    StartChildWorkflow,
    WaitCondition,
    WorkflowContext,
    commands_to_server_commands,
    replay,
)
from tests.applied_messages import applied
from tests.test_cooperative_cancellation import marker, request

Events = list[dict[str, Any]]


AT = "2026-12-23T00:00:01Z"


def signal(name: str = "go") -> Events:
    return applied([{"event_type": "SignalReceived", "payload": {
        "signal_name": name, "signal_id": name, "arguments": serializer.envelope([], codec=serializer.AVRO_CODEC),
    }}])


def held(sequence: int, key: str = "go") -> Events:
    """A condition that was true when the workflow reached it."""
    wait = {"sequence": sequence, "condition_wait_id": f"wait-{sequence}", "condition_key": key}
    return [
        {"event_type": "ConditionWaitOpened", "payload": wait},
        {"event_type": "ConditionWaitSatisfied", "payload": {**wait, "resolved_at": AT}},
    ]


def sent(cls: type, history: Events, **options: Any) -> list[dict[str, Any]]:
    commands = replay(cls, history, [], **options).commands
    return commands_to_server_commands(commands, "queue", size_warning=None)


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


@workflow.defn(name="cancel-loser")
class CancelLoser(Races):
    def run(self, ctx: WorkflowContext) -> Any:
        won = yield ctx.select({
            "work": ctx.schedule_activity("work", []), "go": ctx.wait_condition(lambda: self.go, key="go"),
        })
        yield won.handles["work"].cancel()
        try:
            yield won.handles["work"]
        except DurableOperationCancelled as error:
            return [won.key, error.operation_kind]
        return "not cancelled"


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
def test_the_first_condition_that_holds_wins_and_nothing_else_starts(signals: list[str], key: str, index: int) -> None:
    before = [*activity(1), *(event for name in signals for event in signal(name))]
    wait, resolve, after = sent(Race, before)
    # The wait stands alone: nothing in it names the race.
    assert set(wait) == {"type", "condition_key", "condition_definition_fingerprint"}
    assert (wait["type"], wait["condition_key"]) == ("open_condition_wait", key)
    assert resolve == {"type": "resolve_condition_wait", "sequence": 2}
    assert after["type"] == "schedule_activity"
    (done,) = replay(Race, [*before, *held(2, key), *activity(3, "after")], []).commands
    assert isinstance(done, CompleteWorkflow)
    rest = sorted({"child", "other", "go"} - {key})
    assert done.result == [key, index, True, "condition", rest, "after"]


def test_awaiting_a_member_that_was_not_started_starts_it_once() -> None:
    before = [*signal(), *held(1)]
    (work,) = sent(AwaitLoser, before)
    assert work["type"] == "schedule_activity" and "parallel_group_path" not in work
    (done,) = replay(AwaitLoser, [*before, *activity(2, "slow")], []).commands
    assert isinstance(done, CompleteWorkflow) and done.result == ["go", True, "slow", "slow"]
    failed = [*before, activity(2)[0], {"event_type": "ActivityFailed", "payload": {
        "sequence": 2, "activity_type": "work", "message": "no",
    }}]
    (done,) = replay(AwaitLoser, failed, []).commands
    assert isinstance(done, CompleteWorkflow) and done.result == ["go", True, "failed", "failed"]


def test_cancelling_a_member_that_was_not_started_sends_nothing() -> None:
    assert replay(CancelLoser, [*signal(), *held(1)], []).commands == [CompleteWorkflow(result=["go", "activity"])]


def test_a_cancellation_that_is_due_goes_before_a_decided_race() -> None:
    history = [*activity(1), *signal(), request()]
    due = replay(CleanupAfterRace, history, [], run_id="run-1")
    assert due.commands == []
    assert due.cancellation_delivery == CancellationDelivery("request-1", 2, "parallel", 3)
    # The race in the cleanup is decided too, and its condition is recorded.
    history.append(marker(2, "parallel", sequence_span=3))
    assert [command["type"] for command in sent(CleanupAfterRace, history, run_id="run-1")] == [
        "open_condition_wait", "resolve_condition_wait", "start_timer",
    ]
    history += [*held(5), {"event_type": "TimerFired", "payload": {"sequence": 6}}]
    (done,) = replay(CleanupAfterRace, history, [], run_id="run-1").commands
    assert isinstance(done, CompleteWorkflow) and done.result == "go"


def test_a_false_condition_without_time_has_already_ended() -> None:
    @workflow.defn(name="no-time")
    class NoTime(Races):
        def run(self, ctx: WorkflowContext) -> Any:
            won = yield ctx.select({
                "work": ctx.schedule_activity("work", []),
                "go": ctx.wait_condition(lambda: self.go, key="go", timeout=0),
            })
            return [won.key, won.value]

    (wait,) = sent(NoTime, [])
    assert (wait["type"], wait["timeout_seconds"]) == ("open_condition_wait", 0)
    assert "parallel_group_path" not in wait


@workflow.defn(name="lost-condition")
class LostCondition(Races):
    def run(self, ctx: WorkflowContext, cancel: bool) -> Any:
        won = yield ctx.select({"timer": ctx.start_timer(30), "go": ctx.wait_condition(lambda: self.go, key="go")})
        if cancel:
            yield won.handles["go"].cancel()
        try:
            return [won.key, (yield won.handles["go"])]
        except DurableOperationCancelled as error:
            return [won.key, error.operation_kind]


def lost_race() -> Events:
    """The events of a race that its timer won."""
    timer, wait = commands_to_server_commands(
        replay(LostCondition, [], [False]).commands, "queue", size_warning=None,
    )
    return [
        {"event_type": "TimerScheduled", "payload": {**timer, "sequence": 1, "timer_id": "t"}},
        {"event_type": "ConditionWaitOpened", "payload": {**wait, "sequence": 2, "condition_wait_id": "w"}},
        {"event_type": "TimerFired", "id": "fired", "payload": {**timer, "sequence": 1, "timer_id": "t"}},
        {"event_type": "SelectionResolved", "id": "won", "payload": {
            "selection_group_id": "select-calls:1:2", "selection_group_base_sequence": 1, "selection_group_size": 2,
            "member_key": "timer", "member_index": 0, "member_base_sequence": 1, "member_size": 1,
            "operation_kind": "timer", "operation_identity": "t", "outcome": "completed",
            "resolution_event_id": "fired", "resolution_event_type": "TimerFired",
        }},
    ]


def test_cancelling_a_condition_that_lost_its_race_sends_nothing() -> None:
    """The end of the race ended the wait, and the Server refuses to cancel it again."""
    assert replay(LostCondition, lost_race(), [True]).commands == [CompleteWorkflow(result=["timer", "condition"])]


def test_awaiting_a_condition_that_lost_its_race_waits_for_it_again() -> None:
    (wait,) = replay(LostCondition, lost_race(), [False]).commands
    command = wait.to_server_command("queue")
    assert (command["type"], command["condition_key"]) == ("open_condition_wait", "go")
    assert "parallel_group_path" not in command
    wait, resolve, done = replay(LostCondition, [*lost_race(), *signal()], [False]).commands
    assert resolve.to_server_command("queue") == {"type": "resolve_condition_wait", "sequence": 3}
    assert done == CompleteWorkflow(result=["timer", True])


@pytest.mark.parametrize("first_limit_passes", ["before the second wait", "during the second wait"])
def test_a_second_wait_for_a_condition_that_lost_its_race_has_a_new_time_limit(first_limit_passes: str) -> None:
    @workflow.defn(name="tests.limited-loser")
    class LimitedLoser(Races):
        def run(self, ctx: WorkflowContext) -> Any:
            won = yield ctx.select({
                "timer": ctx.start_timer(30), "go": ctx.wait_condition(lambda: self.go, key="go", timeout=60),
            })
            return [won.key, (yield won.handles["go"])]

    def limit(sequence: int, kind: str, wait: dict[str, Any] | None = None) -> Events:
        return [{"event_type": kind, "payload": {
            **(wait or {}), "sequence": sequence, "timer_id": f"limit-{sequence}", "timer_kind": "condition_timeout",
            "condition_wait_id": f"w{sequence}", "condition_key": "go", "delay_seconds": 60,
        }}]

    race = lost_race()
    first = race[1]["payload"]
    first |= {"timeout_seconds": 60, "condition_wait_id": "w2"}
    race[2:2] = limit(2, "TimerScheduled", first)
    passed = limit(2, "TimerFired", first)
    for before in (race, [*race, *passed]):
        (wait,) = sent(LimitedLoser, before)
        assert (wait["type"], wait["timeout_seconds"]) == ("open_condition_wait", 60)
    opened = [{"event_type": "ConditionWaitOpened", "payload": {**wait, "sequence": 3, "condition_wait_id": "w3"}}]
    opened += limit(3, "TimerScheduled")
    second = [*passed, *opened] if first_limit_passes == "before the second wait" else [*opened, *passed]
    assert replay(LimitedLoser, [*race, *second], []).commands == []
    ended = [*limit(3, "TimerFired"), {"event_type": "ConditionWaitTimedOut", "payload": {
        "sequence": 3, "condition_wait_id": "w3", "condition_key": "go", "timer_id": "limit-3",
    }}]
    assert replay(LimitedLoser, [*race, *second, *ended], []).commands == [CompleteWorkflow(result=["timer", False])]
    _, done = replay(LimitedLoser, [*race, *second, *signal()], []).commands
    assert done == CompleteWorkflow(result=["timer", True])


def test_every_member_starts_when_no_condition_holds() -> None:
    assert [type(command) for command in replay(Race, activity(1), []).commands] == [
        StartChildWorkflow, WaitCondition, WaitCondition,
    ]


def test_a_member_of_an_earlier_selection_cannot_race_again() -> None:
    @workflow.defn(name="tests.raced-twice")
    class RacedTwice:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            first = yield ctx.select([ctx.wait_condition(lambda: True, key="ready"), ctx.start_timer(60)])
            yield ctx.select([first.handles[1], ctx.schedule_activity("charge", [])])

    outcome = replay(RacedTwice, [], [])
    assert isinstance(outcome.commands[-1], FailWorkflow)
    assert "can't be a member again" in outcome.commands[-1].message


def test_a_cancellation_reaches_a_race_that_waits_for_a_condition() -> None:
    outcome = replay(LostCondition, [*lost_race()[:2], request()], [True], run_id="run-1")
    assert outcome.cancellation_delivery == CancellationDelivery("request-1", 1, "parallel", 2)


def test_a_condition_that_raises_in_a_race_fails_the_workflow() -> None:
    @workflow.defn(name="tests.raises-in-a-race")
    class Raises:
        def __init__(self) -> None:
            self.items: list[int] = []

        @workflow.signal("go")
        def go(self) -> None:
            self.items.append(0)

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.select({
                "timer": ctx.start_timer(60),
                "enough": ctx.wait_condition(lambda: bool(self.items) and 1 / self.items[0] > 1, key="enough"),
            })

    opened = [
        {"event_type": kind, "payload": {**command, "sequence": sequence, identity: "one"}}
        for sequence, (kind, identity, command) in enumerate(zip(
            ("TimerScheduled", "ConditionWaitOpened"), ("timer_id", "condition_wait_id"), sent(Raises, []),
            strict=True,
        ), start=1)
    ]
    assert replay(Raises, opened, []).commands == []
    (failed,) = replay(Raises, [*opened, *signal()], []).commands
    assert isinstance(failed, FailWorkflow)
    assert failed.exception_type == "ZeroDivisionError"


def test_a_wait_that_timed_out_can_be_followed_by_one_with_the_same_key() -> None:
    @workflow.defn(name="tests.waits-again")
    class WaitsAgain:
        def __init__(self) -> None:
            self.ready = False

        @workflow.signal("go")
        def go(self) -> None:
            self.ready = True

        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            first = yield ctx.wait_condition(lambda: self.ready, key="go", timeout=1)
            return [first, (yield ctx.wait_condition(lambda: self.ready, key="go", timeout=1))]

    def timed_out(sequence: int) -> Events:
        (wait,) = sent(WaitsAgain, history)
        ids = {"sequence": sequence, "condition_wait_id": f"w{sequence}", "condition_key": "go"}
        timer = {"timer_id": f"t{sequence}", "timer_kind": "condition_timeout", "delay_seconds": 1}
        return [
            {"event_type": "ConditionWaitOpened", "payload": {**wait, **ids}},
            {"event_type": "TimerScheduled", "payload": {**ids, **timer}},
            {"event_type": "TimerFired", "payload": {**ids, **timer}},
            {"event_type": "ConditionWaitTimedOut", "payload": {**ids, "timer_id": f"t{sequence}"}},
        ]

    history: Events = []
    history += timed_out(1)
    history += timed_out(2)[:2]
    assert replay(WaitsAgain, history, []).commands == []
    outcome = replay(WaitsAgain, [*history, *signal()], [])
    assert [command.to_server_command("queue")["type"] for command in outcome.commands] == [
        "resolve_condition_wait", "complete_workflow",
    ]
    assert outcome.commands[-1] == CompleteWorkflow(result=[False, True])


def test_a_cancellation_does_not_go_back_to_a_condition_that_the_workflow_has_passed() -> None:
    """The run is cancelled while a worker holds the task in which the condition becomes true."""
    @workflow.defn(name="tests.passed")
    class Passed:
        def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
            yield ctx.wait_condition(lambda: True, key="one")
            yield ctx.wait_condition(lambda: True, key="two")
            yield ctx.schedule_activity("work", [])

    history = [request(), *held(1, "one"), *held(2, "two"), *activity(3)[:1]]
    outcome = replay(Passed, history, [], run_id="run-1")
    assert outcome.cancellation_delivery == CancellationDelivery("request-1", 3, "activity")
