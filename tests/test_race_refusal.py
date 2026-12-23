"""A condition in a selection wins only when it is true (sdk-python#710)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.workflow import CompleteWorkflow, FailWorkflow, WaitCondition, commands_to_server_commands, replay

FIXTURES = Path(__file__).parent / "fixtures" / "replay_regressions"
OPENED = "2026-12-23T10:00:00.000000Z"
Events = list[dict[str, Any]]


@workflow.defn(name="race-refusal.two")
class TwoConditions:
    def __init__(self) -> None:
        self.approved = self.other = False

    @workflow.signal("approve")
    def approve(self, value: bool) -> None:
        self.approved = value

    @workflow.signal("other")
    def set_other(self, value: bool) -> None:
        self.other = value

    @workflow.update("decide")
    def decide(self, value: bool) -> bool:
        self.approved = value
        return value

    def limit(self) -> int | None:
        return None

    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        first = yield ctx.select({
            "approved": ctx.wait_condition(lambda: self.approved, key="approved", timeout=self.limit()),
            "other": ctx.wait_condition(lambda: self.other, key="other"),
        })
        return [first.key, self.approved, self.other]


@workflow.defn(name="race-refusal.limited")
class LimitedCondition(TwoConditions):
    def limit(self) -> int | None:
        return 60


@workflow.defn(name="race-refusal.raising")
class RaisingCondition(TwoConditions):
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.select({
            "approved": ctx.wait_condition(lambda: bool(self.approved and 1 / 0), key="approved"),
            "other": ctx.start_timer(60),
        })


def row(kind: str, second: int = 0, **payload: Any) -> dict[str, Any]:
    return {"event_type": kind, "recorded_at": f"2026-12-23T10:00:{second:02}.000000Z", "payload": payload}


def signal(name: str, value: bool, second: int = 1) -> dict[str, Any]:
    return row("SignalReceived", second, signal_name=name, value=serializer.envelope([value]), payload_codec="avro")


class History:
    """Records what a Server does with the commands of a race."""

    def __init__(self, cls: type, *, deadlines: bool = True) -> None:
        self.deadlines = deadlines
        self.cls, self.steps, self.events = cls, 0, [row("WorkflowStarted")]
        self.waits: dict[str, dict[str, Any]] = {}
        self.answer(0)

    def commands(self) -> list[Any]:
        return list(replay(
            self.cls, numbered(self.events), [], allow_condition_deadlines=self.deadlines,
        ).commands)

    def answer(self, second: int) -> list[dict[str, Any]]:
        sent = commands_to_server_commands(self.commands(), "queue", size_warning=None)
        for command in sent:
            kind = command.pop("type")
            if kind not in ("open_condition_wait", "start_timer"):
                continue
            self.steps += 1
            name = "condition_wait_id" if kind == "open_condition_wait" else "timer_id"
            opened = {**command, "sequence": self.steps, name: f"{name}-{self.steps}"}
            self.events.append(row(
                "ConditionWaitOpened" if kind == "open_condition_wait" else "TimerScheduled", second, **opened))
            if kind == "open_condition_wait":
                self.waits[command["condition_key"]] = opened
        return sent

    def end(self, key: str, second: int = 1) -> None:
        self.events.append(row("ConditionWaitSatisfied", second, **self.waits[key]))


def numbered(events: Events) -> Events:
    return [{**event, "sequence": number, "id": f"event-{number}"} for number, event in enumerate(events, start=1)]


def test_every_condition_that_is_still_false_opens_again_as_the_same_member() -> None:
    history = History(TwoConditions)
    first = dict(history.waits)
    history.events.append(signal("approve", False))
    history.end("other")
    sent = history.answer(1)
    assert [command["condition_key"] for command in sent] == ["approved", "other"]
    for command in sent:
        opened = first[command["condition_key"]]
        for name in ("condition_wait_occurrence_id", "condition_definition_fingerprint", "parallel_group_path"):
            assert command[name] == opened[name]


def test_the_second_of_two_conditions_wins_when_it_comes_true() -> None:
    history = History(TwoConditions)
    original = history.waits["other"]
    history.events.append(signal("approve", False))
    history.end("other")
    history.answer(1)
    history.events.append(signal("other", True, 2))
    # Only the condition that is true stays unanswered, so that the Server ends it.
    assert [command.condition_key for command in history.commands()] == ["approved"]
    history.end("other", 2)
    ended = len(history.events)
    history.events.append(row("SelectionResolved", 2, **{
        "selection_group_id": "select-calls:1:2", "selection_group_base_sequence": 1, "selection_group_size": 2,
        "member_key": "other", "member_index": 1, "member_base_sequence": 2, "member_size": 1,
        "operation_kind": "condition", "operation_identity": original["condition_wait_id"], "outcome": "completed",
        "resolution_event_id": f"event-{ended}", "resolution_event_type": "ConditionWaitSatisfied",
    }))
    (done,) = history.commands()
    assert isinstance(done, CompleteWorkflow) and done.result == ["other", False, True]


def test_an_update_decides_nothing_while_the_condition_is_false() -> None:
    history = History(TwoConditions)
    refused = {"update_id": "u1", "update_name": "decide", "arguments": serializer.envelope([False]),
               "payload_codec": "avro"}
    history.events.append(row("UpdateApplied", 1, **refused))
    assert [command.condition_key for command in history.commands()] == ["approved", "other"]
    history.events[-1] = row("UpdateApplied", 1, **{**refused, "arguments": serializer.envelope([True])})
    assert [command.condition_key for command in history.commands()] == ["other"]


def test_a_condition_with_its_own_limit_keeps_its_deadline() -> None:
    history = History(LimitedCondition)
    history.events.append(signal("approve", False, 20))
    history.end("other", 20)
    limited, plain = history.answer(20)
    # The Server takes the time from the first opening, whose limit the budget names.
    assert (limited["timeout_seconds"], limited["condition_wait_timeout_budget_seconds"]) == (40, 60)
    assert limited["deadline_policy"] == "occurrence" and "deadline_policy" not in plain


def test_a_limit_without_a_recorded_deadline_is_repeated_as_recorded() -> None:
    """The Server refuses any other limit, and an opening of 2.62.1 fixed no deadline."""
    history = History(LimitedCondition, deadlines=False)
    history.deadlines = True
    history.events.append(signal("approve", False, 20))
    history.end("other", 20)
    limited, _ = history.answer(20)
    assert limited["timeout_seconds"] == 60 and "deadline_policy" not in limited


def test_a_condition_that_raises_fails_the_workflow() -> None:
    history = History(RaisingCondition)
    history.events.append(signal("approve", True))
    (failed,) = history.commands()
    assert isinstance(failed, FailWorkflow) and "division by zero" in failed.message


def test_conditions_in_a_list_are_refused_as_before() -> None:
    @workflow.defn(name="race-refusal.all")
    class All:
        def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
            yield [ctx.wait_condition(lambda: False, key="a"), ctx.wait_condition(lambda: False, key="b")]

    (failed,) = replay(All, [row("WorkflowStarted")], []).commands
    assert isinstance(failed, FailWorkflow) and "use WorkflowContext.select" in failed.message


@pytest.mark.parametrize(("name", "winner_at"), [
    ("a-race-that-a-refusal-won", 9), ("a-race-that-went-on-after-two-refusals", 19),
])
def test_every_prefix_of_a_recorded_race_replays(name: str, winner_at: int) -> None:
    from tests.test_replay_regression_corpus import ApprovalRace

    history = json.loads((FIXTURES / f"{name}.json").read_text())["history"]
    assert history[winner_at - 1]["event_type"] == "SelectionResolved"
    for end in range(2, len(history) + 1):
        commands = replay(ApprovalRace, history[:end], [], run_id="run").commands
        reopened = [command for command in commands if isinstance(command, WaitCondition)]
        # The winner that is in history stays, also the wrong one of 2.62.1.
        assert not reopened if end >= winner_at else len(reopened) <= 1
