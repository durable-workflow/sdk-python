"""The workflow of `test_redrive.py`. Its last activity gets the time of the timer before it."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.workflow import ActivityRetryPolicy, WorkflowContext


@workflow.defn(name="tests.python-redrive-timer-clock")
class RedriveTimerClockWorkflow:
    def run(self, ctx: WorkflowContext, name: str, seconds: int) -> Any:
        greeting = yield ctx.schedule_activity("tests.redrive.first", [name])
        yield ctx.start_timer(seconds)
        timer_clock = ctx.replay_now().isoformat(timespec="microseconds")
        resumed = yield ctx.schedule_activity(
            "tests.redrive.second",
            [greeting, timer_clock],
            retry_policy=ActivityRetryPolicy(max_attempts=1),
        )
        return {"greeting": greeting, "timer_clock": timer_clock, "resumed": resumed}
