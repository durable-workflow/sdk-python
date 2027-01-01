"""A signal or an update finds the workflow where it waits, past the steps that ended in the same workflow task."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, get_args

import pytest

from durable_workflow import serializer, workflow
from tests.applied_messages import answer_update, applied, query_state

MEMO = serializer.envelope({"stage": "b"}, codec="avro")
STEPS: dict[str, tuple[Callable[[workflow.WorkflowContext], Any], str, dict[str, Any]]] = {
    "side effect": (lambda ctx: ctx.side_effect(lambda: 1), "SideEffectRecorded", {
        "result": serializer.envelope(1, codec="avro"),
    }),
    "version": (lambda ctx: ctx.patched("new"), "VersionMarkerRecorded", {
        "change_id": "new", "version": 1, "min_supported": -1, "max_supported": 1,
    }),
    "memo": (lambda ctx: ctx.upsert_memo({"stage": "b"}), "MemoUpserted", {"entries": MEMO, "merged": MEMO}),
    "search attributes": (lambda ctx: ctx.upsert_search_attributes({"Stage": "b"}), "SearchAttributesUpserted", {
        "attributes": {"Stage": "b"}, "attribute_types": {"Stage": "keyword"}, "merged": {"Stage": "b"},
    }),
    "local activity": (lambda ctx: ctx.local_activity("quick", []), "ActivityCompleted", {
        "activity_type": "quick", "execution_mode": "local", "local_activity": True,
        "result": serializer.envelope(1, codec="avro"),
    }),
    "scope": (lambda ctx: None, "CancellationScopeOpened", {
        "schema": "durable-workflow.cancellation-scope/v1", "workflow_run_id": "run-one", "scope_id": "scope-one",
        "parent_scope_id": "root", "shield_parent": False,
    }),
}
#: A condition that is true at once, alone and in a race that it decides.
HELD: dict[str, Callable[[workflow.WorkflowContext], Any]] = {
    "condition": lambda ctx: ctx.wait_condition(lambda: True, key="ready"),
    "race": lambda ctx: ctx.select({
        "ready": ctx.wait_condition(lambda: True, key="ready"), "late": ctx.start_timer(60),
    }),
}
STEPS |= {name: (step, "ConditionWaitOpened", {"condition_key": "ready", "condition_wait_id": "ready"})
          for name, step in HELD.items()}


@workflow.defn(name="stages")
class Stages:
    def __init__(self) -> None:
        self.stage = "before the step"
        self.heard: str | None = None

    @workflow.update("stage")
    def asked(self) -> str:
        return self.stage

    @workflow.signal("note")
    def note(self) -> None:
        self.heard = self.stage

    @workflow.query("heard")
    def what(self) -> str | None:
        return self.heard

    def run(self, ctx: workflow.WorkflowContext, step: str):  # type: ignore[no-untyped-def]
        race = yield ctx.select({"work": ctx.schedule_activity("work", []), "soon": ctx.start_timer(1)})

        def waits():  # type: ignore[no-untyped-def]
            self.stage = "after the step"
            yield race.handles["work"]

        if step == "scope":
            yield from ctx.cancellation_scope(waits)
        else:
            yield STEPS[step][0](ctx)
            yield from waits()


def history(step: str, *, arrives_first: bool) -> list[dict[str, Any]]:
    _, kind, payload = STEPS[step]
    begun = {"event_type": "WorkflowStarted", "payload": {}}
    race = workflow.commands_to_server_commands(
        workflow.replay(Stages, [begun], [step], run_id="run-one").commands, "queue", size_warning=None,
    )
    work, timer = ({**command, "sequence": place} for place, command in enumerate(race, start=1))
    empty = serializer.envelope([], codec="avro")
    messages = [
        {"event_type": "SignalReceived", "payload": {
            "signal_name": "note", "signal_id": "s", "arguments": empty, "payload_codec": "avro"}},
        {"event_type": "UpdateAccepted", "payload": {
            "update_name": "stage", "update_id": "u", "arguments": empty, "payload_codec": "avro"}},
    ]
    events = applied([
        begun,
        {"event_type": "ActivityScheduled", "payload": {**work, "activity_execution_id": "work"}},
        {"event_type": "TimerScheduled", "payload": {**timer, "timer_id": "soon"}},
        *(messages if arrives_first else []),
        {"event_type": "TimerFired", "payload": {**timer, "timer_id": "soon"}, "id": "fired"},
        {"event_type": "SelectionResolved", "payload": {
            "selection_group_id": timer["parallel_group_id"], "selection_group_base_sequence": 1,
            "selection_group_size": 2, "member_key": "soon", "member_index": 1, "member_base_sequence": 2,
            "member_size": 1, "operation_kind": "timer", "operation_identity": "soon", "outcome": "completed",
            "resolution_event_id": "fired", "resolution_event_type": "TimerFired",
        }},
        {"event_type": kind, "payload": {**payload, "sequence": 3}},
        *([{"event_type": "ConditionWaitSatisfied", "payload": {**payload, "sequence": 3}}] if step in HELD else []),
        *([] if arrives_first else messages),
    ])
    return [
        {"id": f"event-{place}", **event, "sequence": place, "namespace": "tenant"}
        for place, event in enumerate(events, start=1)
    ]


@pytest.mark.parametrize("arrives_first", [True, False])
@pytest.mark.parametrize("step", STEPS)
def test_a_message_finds_the_workflow_where_it_waited(step: str, arrives_first: bool) -> None:
    events = history(step, arrives_first=arrives_first)
    where = "before the step" if arrives_first else "after the step"
    assert getattr(answer_update(Stages, events, [step], "u", run_id="run-one"), "result", None) == where
    assert query_state(Stages, events, [step], "heard", run_id="run-one") == where


def test_each_command_says_whether_the_workflow_goes_on_after_it() -> None:
    goes_on = {command.__name__ for command in get_args(workflow.Command) if getattr(command, "_goes_on", False)}
    assert goes_on == {
        "RecordLocalActivity", "RecordSideEffect", "RecordVersionMarker", "UpsertMemo", "UpsertSearchAttributes",
        "CancelDurableOperation", "RequestScopeCancellation",
    }
    assert {command.__name__ for command in get_args(workflow.Command)} - goes_on == {
        "ScheduleActivity", "StartTimer", "StartChildWorkflow", "NexusServiceCall", "SignalExternalWorkflow",
        "WaitCondition",  # unless it's true at once
        "CompleteWorkflow", "FailWorkflow", "ContinueAsNew", "CompleteUpdate", "FailUpdate", "_ResolveConditionWait",
    }
