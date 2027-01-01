"""A workflow awaits a step from outside in a cancelled scope: here the loser of an earlier race.

The scope's cancellation arrives at that await at once. The step goes on, and a later await gives its own end.
The runs are from Server 3.85.0.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, workflow
from durable_workflow.workflow import CompleteWorkflow, ReplayOutcome, WorkflowContext
from durable_workflow.workflow import replay as replay_run

FIXTURE = Path(__file__).parent / "fixtures" / "step-from-outside-a-cancelled-scope.json"
RUNS: dict[str, dict[str, Any]] = json.loads(FIXTURE.read_text(encoding="utf-8")) if FIXTURE.exists() else {}


@workflow.defn(name="outside")
class AwaitsAStepFromOutside:
    def run(self, ctx: WorkflowContext, where: str) -> Generator[Any, Any, list[str]]:
        said: list[str] = []

        def start() -> Generator[Any, Any, Any]:
            race = yield ctx.select({"limit": ctx.start_timer(1), "step": ctx.start_child_workflow("sleeper", [])})
            return race.handles["step"]

        def see(step: Any) -> Generator[Any, Any, None]:
            try:
                yield step
                said.append("ended")
            except CancellationScopeCancelled:
                said.append("cancelled")

        def cancelled(scope: Any, step: Any) -> Generator[Any, Any, Any]:
            step = step or (yield from start())
            yield scope.cancel("stop")
            yield from see(step)
            return step

        def around(scope: Any) -> Generator[Any, Any, Any]:
            step = yield from start()
            yield from ctx.cancellation_scope(lambda inner: cancelled(inner, step))
            return step

        if where == "around":
            step = yield from ctx.cancellation_scope(around)
        else:
            early = (yield from start()) if where == "run" else None
            step = yield from ctx.cancellation_scope(lambda scope: cancelled(scope, early))
        yield from see(step)
        return said


def up_to(name: str, last: str) -> ReplayOutcome:
    run = RUNS[name]
    kinds = [event["event_type"] for event in run["history"]]
    return replay_run(
        AwaitsAStepFromOutside, run["history"][:kinds.index(last)], [name],
        workflow_id=run["workflow_id"], run_id=run["run_id"],
    )


@pytest.mark.parametrize("name", RUNS)
def test_the_cancellation_arrives_where_the_workflow_awaits_the_step(name: str) -> None:
    delivery = up_to(name, "CancellationScopeDeliveryPrepared").cancellation_scope_delivery
    assert delivery is not None
    boundary = delivery.boundary
    step = 2 if name == "run" else 3
    assert (boundary.call_kind, boundary.operation_sequence, boundary.operation_sequence_span) == (
        "selection_handle", step, 1)


@pytest.mark.parametrize("name", RUNS)
def test_only_a_step_of_the_scope_itself_stays_cancelled(name: str) -> None:
    [command] = up_to(name, "WorkflowCompleted").commands
    assert isinstance(command, CompleteWorkflow)
    assert command.result == ["cancelled", "cancelled" if name == "scope" else "ended"]
