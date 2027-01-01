"""A run survives a name that the Server records differently, and goes on when the code is corrected (.github#989)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow._unyielded import RefusedCall
from durable_workflow.errors import NonDeterministicReplayError
from durable_workflow.workflow import CompleteWorkflow, FailWorkflow, WorkflowContext, replay

Step = Callable[[WorkflowContext, str], Any]
STARTED = {"event_type": "WorkflowStarted", "payload": {}}
STEPS: dict[str, tuple[Step, str, dict[str, Any]]] = {
    "activity": (lambda ctx, name: ctx.schedule_activity(name, []), "ActivityScheduled", {"activity_type": "x"}),
    "child": (lambda ctx, name: ctx.start_child_workflow(name), "ChildWorkflowScheduled", {"child_workflow_type": "x"}),
    "condition": (lambda ctx, name: ctx.wait_condition(lambda: False, key=name), "ConditionWaitOpened",
                  {"condition_key": "x", "condition_wait_id": "wait-1"}),
    "patch": (lambda ctx, name: ctx.patched(name), "VersionMarkerRecorded",
              {"change_id": "x", "version": 1, "min_supported": -1, "max_supported": 1}),
}


def _commands(step: Step, name: str, *history: dict[str, Any]) -> list[Any]:
    @workflow.defn(name="names")
    class Names:
        def run(self, ctx: WorkflowContext) -> Any:
            return (yield step(ctx, name))

    return replay(Names, [STARTED, *history], []).commands


@pytest.mark.parametrize("kind", STEPS)
def test_a_run_waits_for_the_corrected_name(kind: str) -> None:
    step, event_type, payload = STEPS[kind]
    recorded = {"event_type": event_type, "payload": {"sequence": 1, **payload}}
    with pytest.raises(NonDeterministicReplayError):
        _commands(step, "x ", recorded)
    assert not any(isinstance(command, FailWorkflow) for command in _commands(step, "x", recorded))


@pytest.mark.parametrize("kind", STEPS)
def test_a_new_step_does_not_fail_the_run(kind: str) -> None:
    assert not any(isinstance(command, FailWorkflow) for command in _commands(STEPS[kind][0], "x "))


@pytest.mark.parametrize("name", ["", "  "])
def test_an_empty_change_id_does_not_fail_the_run(name: str) -> None:
    with pytest.raises(NonDeterministicReplayError, match="require a stable non-empty change ID"):
        _commands(STEPS["patch"][0], name)


@pytest.mark.parametrize("attributes", [{"stage": {}}, {"stage": ["a", 1]}, {}])
def test_a_wrong_search_attribute_does_not_fail_the_run(attributes: dict[str, Any]) -> None:
    with pytest.raises(RefusedCall, match="search attribute"):
        _commands(lambda ctx, name: ctx.upsert_search_attributes(attributes), "")


def test_a_member_of_a_decided_race_never_begins() -> None:
    @workflow.defn(name="race")
    class Race:
        def run(self, ctx: WorkflowContext) -> Any:
            won = yield ctx.select({
                "ready": ctx.wait_condition(lambda: True), "charge": ctx.schedule_activity("charge ", []),
            })
            return won.key

    done = replay(Race, [STARTED], []).commands[-1]
    assert isinstance(done, CompleteWorkflow) and done.result == "ready"
