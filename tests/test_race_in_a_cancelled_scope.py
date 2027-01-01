"""A race that its condition decides at once, in a scope that the workflow has just cancelled.

History holds that condition alone, and the scope's cancellation is delivered there, as for the same
wait without a race. The runs are from Server 3.84.0.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, workflow
from durable_workflow.workflow import CompleteWorkflow, ReplayOutcome, WorkflowContext
from durable_workflow.workflow import replay as replay_run

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "race-in-a-cancelled-scope.json").read_text(encoding="utf-8"),
)


@workflow.defn(name="decided")
class DecidedInACancelledScope:
    def run(self, ctx: WorkflowContext, how: str) -> Generator[Any, Any, str]:
        def body(scope: Any) -> Generator[Any, Any, str]:
            yield scope.cancel("stop")
            wait = ctx.wait_condition(lambda: "true" in how, key="go", timeout=0 if "no-time" in how else None)
            # The predicate stood in another file when the run was recorded.
            wait = replace(wait, condition_definition_fingerprint=None)
            timer = ctx.start_timer(600)
            if "alone" in how:
                yield wait
            else:
                yield ctx.select({"wait": wait, "timer": timer} if "first" in how else {"timer": timer, "wait": wait})
            return "went on"

        try:
            return (yield from ctx.cancellation_scope(body))
        except CancellationScopeCancelled:
            return "cancelled"


def up_to(name: str, last: str) -> ReplayOutcome:
    run = RUNS[name]
    kinds = [event["event_type"] for event in run["history"]]
    return replay_run(
        DecidedInACancelledScope, run["history"][:kinds.index(last) + 1], [run["how"]],
        workflow_id=run["workflow_id"], run_id=run["run_id"],
    )


@pytest.mark.parametrize("name", [name for name in RUNS if "no-time" in name])
def test_the_cancellation_goes_to_the_condition(name: str) -> None:
    delivery = up_to(name, "TimerFired").cancellation_scope_delivery
    assert delivery is not None
    assert (delivery.boundary.sequence, delivery.boundary.call_kind, delivery.boundary.sequence_span) == (
        3, "condition", 1)


@pytest.mark.parametrize("name", RUNS)
def test_the_whole_run_replays(name: str) -> None:
    [command] = up_to(name, "WorkflowCompleted").commands
    assert isinstance(command, CompleteWorkflow)
    assert command.result == ("went on" if "true" in name else "cancelled")
    if "true" in name:
        assert isinstance(up_to(name, "ConditionWaitSatisfied").commands[0], CompleteWorkflow)
