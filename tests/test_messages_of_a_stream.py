"""Messages of a stream reach the workflow once each and in order.

The histories are recorded on Server 3.77.0. The letters in a name are what the workflow does: read
``inbox`` (r) or ``other`` (o), read a batch of ``inbox`` (B), wait for an update (u), a timer (T), an
activity (a), and a cancellation scope around the steps in parentheses.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import workflow
from durable_workflow.workflow import (
    CompleteWorkflow,
    ReplayOutcome,
    WorkflowContext,
    replay,
)

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "messages-of-a-stream.json").read_text(encoding="utf-8"),
)


@workflow.defn(name="mx")
class Reading:
    def __init__(self) -> None:
        self.signals = self.updates = 0

    @workflow.signal("go")
    def go(self) -> None:
        self.signals += 1

    @workflow.update("up")
    def up(self) -> int:
        self.updates += 1
        return self.updates

    def run(self, ctx: WorkflowContext, steps: str, seconds: int, got: list[str]) -> Generator[Any, Any, str]:
        def take(steps: str) -> Generator[Any, Any, None]:
            if steps.startswith("("):
                yield from ctx.cancellation_scope(lambda _: take(steps[1:-1]))
                return
            for index, step in enumerate(steps):
                if step == "(":
                    yield from take(steps[index:])
                    return
                if step == "B":
                    batch = yield from ctx.message_stream("inbox").receive(10)
                    got.append(f"[{' '.join(message.message_id for message in batch)}]")
                elif step in "ro":
                    message = yield from ctx.message_stream("inbox" if step == "r" else "other").receive_one()
                    got.append(message.message_id)
                elif step == "u":
                    wait = ctx.wait_condition(lambda: self.updates >= 1, key="u1")
                    # The predicate stood in another file when the run was recorded.
                    yield replace(wait, condition_definition_fingerprint=None)
                else:
                    yield ctx.start_timer(seconds) if step == "T" else ctx.schedule_activity("ok", [])

        yield from take(steps)
        return " ".join(got)


def cold(name: str, events: int | None = None) -> ReplayOutcome:
    run = RUNS[name]
    return replay(
        Reading, run["history"][:events], json.loads(json.dumps(run["arguments"])),
        workflow_id=run["workflow_id"], run_id=run["run_id"],
    )


@pytest.mark.parametrize("name", RUNS)
def test_the_workflow_reads_each_message_once_and_in_order(name: str) -> None:
    [last] = cold(name).commands
    assert isinstance(last, CompleteWorkflow)
    assert last.result == RUNS[name]["read"]


@pytest.mark.parametrize("name", RUNS)
def test_each_task_replays(name: str) -> None:
    history = RUNS[name]["history"]
    tasks = [index for index, event in enumerate(history) if event["event_type"] in {
        "SignalApplied", "TimerFired", "ActivityCompleted",
    }]
    for index in tasks:
        cold(name, index + 1)
