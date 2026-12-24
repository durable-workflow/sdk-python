"""A stream message that arrived after sdk-python 2.63.1 got a task, and that it read in the same task.

2.63.1 read the history again after it had opened a scope or delivered a cancellation, and took every
message of a stream that was there. The runs began with it on Server 3.76.0, read "m1" that way, and
continued with this SDK on 3.77.0, where they read "m2". In "timer" nothing made 2.63.1 read again, so
it waited for the message.
"""

from __future__ import annotations

import json
from collections.abc import Generator
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, WorkflowCancelled, workflow
from durable_workflow.workflow import CompleteWorkflow, FailWorkflow, WorkflowContext, replay

RUNS: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "fixtures" / "messages-while-2-63-held-the-task.json").read_text(encoding="utf-8"),
)


@workflow.defn(name="late")
class Late:
    read: list[str]

    def __init__(self) -> None:
        self.signals = 0

    @workflow.signal("on")
    def on(self) -> None:
        self.signals += 1

    def run(self, ctx: WorkflowContext, how: str) -> Generator[Any, Any, str]:
        got = Late.read = []

        def read() -> Generator[Any, Any, None]:
            got.append((yield from ctx.message_stream("inbox").receive_one()).message_id)

        def rest() -> Generator[Any, Any, None]:
            yield ctx.schedule_activity("ok", [])
            wait = ctx.wait_condition(lambda: self.signals > 0, key="on")
            # The predicate stood in another file when the run was recorded.
            yield replace(wait, condition_definition_fingerprint=None)

        def body(_: Any = None) -> Generator[Any, Any, None]:
            yield from read()
            yield from rest()

        if "timer" in how:
            yield ctx.start_timer(2)
        try:
            yield from (ctx.cancellation_scope(body) if "scope" in how else body())
        except (WorkflowCancelled, CancellationScopeCancelled):
            with ctx.cancellation_shield():
                yield from body()
                yield from read()
                yield ctx.side_effect(lambda: None)
            raise
        yield from read()
        yield ctx.side_effect(lambda: None)
        return "done"


@pytest.mark.parametrize("how", RUNS)
def test_the_run_reads_both_messages(how: str) -> None:
    run = RUNS[how]
    kinds = [event["event_type"] for event in run["history"]]
    for events in [index + 1 for index, kind in enumerate(kinds) if kind in {"ActivityCompleted", "SignalApplied"}]:
        replay(Late, run["history"][:events], [how], workflow_id=run["workflow_id"], run_id=run["run_id"])
    outcome = replay(Late, run["history"], [how], workflow_id=run["workflow_id"], run_id=run["run_id"])
    assert isinstance(outcome.commands[-1], FailWorkflow if "cancel" in how else CompleteWorkflow)
    assert Late.read == ["m1", "m2"]


@pytest.mark.parametrize("how", [how for how in RUNS if how != "timer"])
def test_the_message_arrived_after_the_task_had_begun(how: str) -> None:
    history = RUNS[how]["history"]
    kinds = [event["event_type"] for event in history]
    step = history[kinds.index("ActivityScheduled")]
    received = history[kinds.index("SignalReceived")]
    assert datetime.fromisoformat(step["payload"]["task"]["leased_at"].replace("Z", "+00:00")) < (
        datetime.fromisoformat(received["recorded_at"].replace("Z", "+00:00"))
    )
