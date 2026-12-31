"""A value that no payload can hold fails the task, whatever the workflow does with the error (.github#1058)."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from durable_workflow import WorkflowStreamAppendItem, workflow
from durable_workflow._unyielded import UnencodableValue
from durable_workflow.workflow import CompleteWorkflow, WorkflowContext, replay

SCHEDULED: list[dict[str, Any]] = [
    {"event_type": "WorkflowStarted", "payload": {}},
    {"event_type": "ActivityScheduled", "payload": {"sequence": 1, "activity_type": "step"}},
]


def nested() -> Any:
    value = None
    for _ in range(1025):
        value = {"in": value}
    return value


STEPS: dict[str, Callable[[WorkflowContext, Any], Any]] = {
    "activity": lambda ctx, bad: ctx.schedule_activity("step", [bad]),
    "local activity": lambda ctx, bad: ctx.local_activity("step", [bad]),
    "child": lambda ctx, bad: ctx.start_child_workflow("child", [bad]),
    "signal": lambda ctx, bad: ctx.signal_external_workflow("other", "note", [bad]),
    "service operation": lambda ctx, bad: ctx.call_nexus_service("pay", "invoices", "create", [bad]),
    "continue as new": lambda ctx, bad: ctx.continue_as_new(bad),
    "memo": lambda ctx, bad: ctx.upsert_memo({"note": bad}),
    "stream": lambda ctx, bad: ctx.append_workflow_stream("output", [WorkflowStreamAppendItem(payload=bad)]),
    "group": lambda ctx, bad: [ctx.schedule_activity("step", [1]), ctx.schedule_activity("step", [bad])],
    "race": lambda ctx, bad: ctx.select({"step": ctx.schedule_activity("step", [bad]), "timer": ctx.sleep(1)}),
}


@workflow.defn(name="unencodable")
class Flow:
    def run(self, ctx: WorkflowContext, step: Any, bad: Any, ignores: bool) -> Any:
        try:
            yield step(ctx, bad)
        except Exception:
            if not ignores:
                raise
        yield ctx.schedule_activity("step", ["after"])
        return "done"


@pytest.mark.parametrize("ignores", [False, True])
@pytest.mark.parametrize("name", STEPS)
def test_a_step_with_a_value_nested_too_deeply_fails_the_task(name: str, ignores: bool) -> None:
    with pytest.raises(UnencodableValue, match="nested too deeply|nesting exceeds 1024 levels"):
        replay(Flow, [], [STEPS[name], nested(), ignores])


@pytest.mark.parametrize("bad", [object(), 2**63, float("nan")])
@pytest.mark.parametrize("ignores", [False, True])
def test_a_memo_with_a_value_that_avro_does_not_know_fails_the_task(bad: Any, ignores: bool) -> None:
    with pytest.raises(UnencodableValue, match="memo value 'note'"):
        replay(Flow, [], [STEPS["memo"], bad, ignores])


@pytest.mark.parametrize("bad", [object(), 2**63, float("nan")])
@pytest.mark.parametrize("ignores", [False, True])
def test_a_stream_item_that_avro_does_not_know_fails_the_task(bad: Any, ignores: bool) -> None:
    with pytest.raises(UnencodableValue, match="item 0"):
        replay(Flow, [], [STEPS["stream"], bad, ignores])


def test_the_failed_call_never_takes_the_record_of_the_next_step() -> None:
    with pytest.raises(UnencodableValue):
        replay(Flow, SCHEDULED, [STEPS["activity"], nested(), True])


@pytest.mark.parametrize("waits", [False, True])
def test_a_result_nested_too_deeply_fails_the_task(waits: bool) -> None:
    @workflow.defn(name="deep-result")
    class Result:
        def run(self, ctx: WorkflowContext) -> Any:
            if waits:
                yield ctx.side_effect(lambda: 1)
            return nested()

    with pytest.raises(UnencodableValue, match="workflow's result"):
        replay(Result, [], [])


def test_an_error_of_the_workflow_s_own_recursion_still_fails_the_run() -> None:
    @workflow.defn(name="endless")
    class Endless:
        def run(self, ctx: WorkflowContext) -> Any:
            yield ctx.side_effect(lambda: 1)
            return self.again()

        def again(self) -> Any:
            return self.again()

    commands = replay(Endless, [], []).commands
    assert not any(isinstance(command, CompleteWorkflow) for command in commands)
    assert type(commands[-1]).__name__ == "FailWorkflow"
