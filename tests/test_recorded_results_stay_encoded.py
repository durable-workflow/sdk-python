"""A replay decodes a recorded result only for the step that gets it (sdk-python#828)."""

from __future__ import annotations

import copy
import gc
import weakref
from typing import Any

import pytest

from durable_workflow import serializer, workflow
from durable_workflow.errors import PayloadTypeMismatch
from tests.test_durable_selection import _activity_completed, _activity_scheduled, _winner_marker

STEPS = 5


class Rows(list[Any]):
    """A list that can have weak references."""


def history(*blobs: str, event: str = "ActivityCompleted", **details: Any) -> list[dict[str, Any]]:
    return [
        {"event_type": event, "sequence": number,
         "payload": {"sequence": number, "payload_codec": "avro", "result": blob, **details}}
        for number, blob in enumerate(blobs, start=1)
    ]


STEP_KINDS = {
    "activity": ("ActivityCompleted", lambda ctx: ctx.schedule_activity("read", [])),
    "local activity": ("ActivityCompleted", lambda ctx: ctx.local_activity("read", [])),
    "child": ("ChildRunCompleted", lambda ctx: ctx.start_child_workflow("read", [])),
    "side effect": ("SideEffectRecorded", lambda ctx: ctx.side_effect(lambda: None)),
}


@pytest.mark.parametrize("kind", STEP_KINDS)
@pytest.mark.parametrize("query", [False, True])
def test_only_the_step_that_gets_a_result_holds_it(monkeypatch: pytest.MonkeyPatch, kind: str, query: bool) -> None:
    event, step = STEP_KINDS[kind]
    decoded: list[weakref.ref[Rows]] = []
    alive: list[tuple[int, int]] = []
    decode = workflow._decode_history_result

    def tracked(*args: Any, **options: Any) -> Rows:
        rows = Rows(decode(*args, **options))
        decoded.append(weakref.ref(rows))
        return rows

    @workflow.defn(name="tests.many-results")
    class Many:
        def __init__(self) -> None:
            self.total = 0

        @workflow.query("total")
        def read(self) -> int:
            return self.total

        def run(self, ctx: workflow.WorkflowContext) -> workflow.WorkflowGenerator:
            for _ in range(STEPS):
                self.total += len((yield step(ctx)))
                gc.collect()
                alive.append((len(decoded), sum(rows() is not None for rows in decoded)))
            yield ctx.start_timer(60)

    monkeypatch.setattr(workflow, "_decode_history_result", tracked)
    details = {"local_activity": True, "execution_mode": "local"} if kind == "local activity" else {}
    events = history(*[serializer.encode(["row"] * 3)] * STEPS, event=event, **details)
    if query:
        assert workflow.query_state(Many, events, [], "total", payload_codec="avro") == 3 * STEPS
    else:
        assert isinstance(workflow.replay(Many, events, [], payload_codec="avro").commands[0], workflow.StartTimer)
    assert [count for count, _ in alive] == [1, 2, 3, 4, 5]
    assert max(held for _, held in alive) == 1


def test_a_damaged_result_fails_the_task_at_its_step() -> None:
    reached: list[int] = []

    @workflow.defn(name="tests.damaged-result")
    class Damaged:
        def run(self, ctx: workflow.WorkflowContext) -> workflow.WorkflowGenerator:
            for number in range(3):
                yield ctx.schedule_activity("read", [])
                reached.append(number)

    events = history(serializer.encode(1), "AAAA", serializer.encode(3))
    with pytest.raises(PayloadTypeMismatch) as failure:
        workflow.replay(Damaged, events, [], payload_codec="avro")
    assert (failure.value.workflow_sequence, failure.value.history_sequence) == (2, 2)
    assert reached == [0]


@workflow.defn(name="tests.changed-results")
class Changed:
    """Changes each value that it gets, and reads a race's member twice."""

    def __init__(self) -> None:
        self.seen: list[Any] = []

    @workflow.query("seen")
    def read(self) -> list[Any]:
        return self.seen

    def run(self, ctx: workflow.WorkflowContext) -> workflow.WorkflowGenerator:
        race = yield ctx.select({
            "slow": ctx.schedule_activity("slow-activity", []), "fast": ctx.schedule_activity("fast-activity", []),
        })
        won = race.result()
        self.seen.append(list(won))
        won.append("changed")
        for _ in range(2):
            for member in ("fast", "slow"):
                rows = yield race.handles[member].await_result()
                self.seen.append(list(rows))
                rows.append("changed")
        yield ctx.start_timer(60)


def test_a_result_that_the_workflow_changed_is_as_recorded_when_it_is_read_again() -> None:
    events = [
        _activity_scheduled(0, "slow"), _activity_scheduled(1, "fast"),
        _activity_completed(1, "fast", ["first"]), _winner_marker(), _activity_completed(0, "slow", ["second"]),
    ]
    before = copy.deepcopy(events)
    expected = [["first"], ["first"], ["second"], ["first"], ["second"]]
    for _ in range(2):
        assert workflow.query_state(Changed, events, [], "seen", payload_codec="avro") == expected
        assert isinstance(workflow.replay(Changed, events, [], payload_codec="avro").commands[0], workflow.StartTimer)
    assert events == before
