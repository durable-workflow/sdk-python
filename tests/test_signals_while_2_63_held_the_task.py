"""Signals that arrived after sdk-python 2.63.1 got a task, and whose handlers ran in the same task.

2.63.1 read the history again after it had opened a scope or delivered a cancellation. The runs began
with it on Server 3.76.0. Two signals arrived in between, a plain read of the state and a condition saw
both, and then an activity got what the workflow had read. This SDK continued the runs on 3.77.0.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, serializer, workflow
from durable_workflow.workflow import CompleteWorkflow, FailWorkflow, WaitCondition, WorkflowContext, replay

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "signals-while-2-63-held-the-task.json").read_text(encoding="utf-8"),
)


def elsewhere(wait: WaitCondition) -> WaitCondition:
    """The predicate stood in another file when the run was recorded."""
    return replace(wait, condition_definition_fingerprint=None)


@workflow.defn(name="late")
class Late:
    reported: list[str]

    def __init__(self) -> None:
        self.released = self.signals = 0

    @workflow.signal("on")
    def on(self) -> None:
        self.released += 1

    @workflow.signal("s")
    def signal(self) -> None:
        self.signals += 1

    def run(self, ctx: WorkflowContext, how: str) -> Generator[Any, Any, str]:
        got: list[str] = []
        Late.reported = []

        def read(count: int = 2) -> Generator[Any, Any, None]:
            got.append(str(self.signals))
            yield elsewhere(ctx.wait_condition(lambda: self.signals >= count, key=f"s{count}"))
            got.append(str(self.signals))

        def body(_: Any = None) -> Generator[Any, Any, None]:
            yield from read()
            Late.reported.append(" ".join(got))
            yield ctx.schedule_activity("ok", [" ".join(got)])
            yield elsewhere(ctx.wait_condition(lambda: self.released > 0, key="on"))

        if "timer" in how:
            yield ctx.start_timer(2)
        try:
            yield from (ctx.cancellation_scope(body) if "scope" in how else body())
        except (WorkflowCancelled, CancellationScopeCancelled):
            with ctx.cancellation_shield():
                yield from body()
                yield from read(4)
                yield ctx.side_effect(lambda: None)
            raise
        yield from read(4)
        yield ctx.side_effect(lambda: None)
        return "done"


@pytest.mark.parametrize("how", RUNS)
def test_the_workflow_reads_what_it_read_with_2_63(how: str) -> None:
    run = RUNS[how]
    outcome = replay(Late, run["history"], [how], workflow_id=run["workflow_id"], run_id=run["run_id"])
    assert isinstance(outcome.commands[-1], FailWorkflow if "cancel" in how else CompleteWorkflow)
    [arguments] = [
        serializer.decode_envelope(event["payload"]["activity"]["arguments"]) for event in run["history"]
        if event["event_type"] == "ActivityScheduled"
    ]
    assert Late.reported == arguments
