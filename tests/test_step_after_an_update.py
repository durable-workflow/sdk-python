"""A run handles updates while it waits. The Server gives their events the sequence of the workflow's next step.

They are no record of that step: it starts as it does without them.
"""

from __future__ import annotations

from collections.abc import Callable, Generator
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.errors import CancellationScopeNotSupported
from durable_workflow.workflow import RecordLocalActivity, ReplayOutcome, WorkflowContext

Step = Callable[[WorkflowContext], Any]

STEPS: dict[str, Step] = {
    "activity": lambda ctx: ctx.schedule_activity("note", []),
    "child": lambda ctx: ctx.start_child_workflow("note", []),
    "condition": lambda ctx: ctx.wait_condition(lambda: False, key="never", timeout=1),
    "group": lambda ctx: [ctx.schedule_activity("note", []), ctx.schedule_activity("note", [])],
    "local activity": lambda ctx: ctx.local_activity("note", []),
    "local activities": lambda ctx: [ctx.local_activity("note", []), ctx.local_activity("note", [])],
    "local activity and a timer": lambda ctx: [ctx.local_activity("note", []), ctx.start_timer(1)],
    "race": lambda ctx: ctx.select({"timer": ctx.start_timer(1), "activity": ctx.schedule_activity("note", [])}),
}


def after(updates: int, step: Step, *, shield: bool = False) -> ReplayOutcome:
    @workflow.defn(name="tests.after-an-update")
    class Waits:
        def run(self, ctx: WorkflowContext) -> Generator[Any, Any, Any]:
            if not shield:
                yield ctx.start_timer(3)
                return (yield step(ctx))
            with ctx.cancellation_shield():
                yield ctx.start_timer(3)
                return (yield step(ctx))

        @workflow.update("note")
        def note(self) -> str:
            return "noted"

    history: list[dict[str, Any]] = [{"event_type": "TimerScheduled", "payload": {
        "sequence": 1, "timer_id": "timer", "delay_seconds": 3, "fire_at": "2027-01-01T00:00:03Z",
    }}]
    for number in range(updates):
        update = {"update_id": f"update-{number}", "update_name": "note"}
        history += [
            {"event_type": "UpdateAccepted", "payload": update},
            {"event_type": "UpdateApplied", "payload": {**update, "sequence": 2}},
            {"event_type": "UpdateCompleted", "payload": {**update, "sequence": 2, "result": None}},
        ]
    history.append({"event_type": "TimerFired", "payload": {"sequence": 1, "timer_id": "timer", "delay_seconds": 3}})
    return workflow.replay(Waits, history, [], workflow_id="workflow", run_id="run", payload_codec="avro")


@pytest.mark.parametrize("name", STEPS)
@pytest.mark.parametrize("updates", [1, 2])
def test_the_step_starts_as_without_an_update(name: str, updates: int) -> None:
    found, plain = after(updates, STEPS[name]), after(0, STEPS[name])
    assert [type(command) for command in found.commands] == [type(command) for command in plain.commands]
    assert (found.prepared_local_activity is None, found.prepared_local_activity_group is None) == (
        plain.prepared_local_activity is None, plain.prepared_local_activity_group is None)
    assert found.commands or found.prepared_local_activity_group is not None


@pytest.mark.parametrize("name", ["local activity", "local activities"])
def test_local_activities_in_a_shield_run_with_the_task(name: str) -> None:
    """The Server would end an admitted one if the run were cancelled."""
    outcome = after(1, STEPS[name], shield=True)
    assert {type(command) for command in outcome.commands} == {RecordLocalActivity}
    assert (outcome.prepared_local_activity, outcome.prepared_local_activity_group) == (None, None)


def test_a_list_that_a_shield_cannot_hold_is_refused_before_it_starts() -> None:
    with pytest.raises(CancellationScopeNotSupported, match="a list of their own"):
        after(1, STEPS["local activity and a timer"], shield=True)
