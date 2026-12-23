"""Workflows that read the time, for test_now and the replay corpus."""
from __future__ import annotations

from typing import Any

from durable_workflow import activity, workflow
from durable_workflow.errors import ActivityFailed


@activity.defn(name="tests.now.work")
def work(outcome: str) -> str:
    if outcome == "refused":
        raise ValueError(outcome)
    return outcome


@workflow.defn(name="tests.now.reminder")
class ReminderWorkflow:
    """It takes another way when ``ctx.now()`` moved on during the timer."""

    def __init__(self) -> None:
        self.paid = False

    @workflow.signal("paid")
    def on_paid(self) -> None:
        self.paid = True

    def run(self, ctx: Any) -> Any:
        yield ctx.start_timer(1)
        if ctx.now() > ctx.start_time:
            path = yield ctx.schedule_activity("tests.now.work", ["late"])
        else:
            path = yield ctx.side_effect(lambda: "early")
        yield ctx.wait_condition(lambda: self.paid, key="paid")
        yield ctx.start_timer(1)
        return [path, ctx.now() > ctx.start_time]


@workflow.defn(name="tests.now.steps")
class StepsWorkflow:
    """The time after each kind of step."""

    def __init__(self) -> None:
        self.signals = 0

    @workflow.signal("go")
    def on_go(self) -> None:
        self.signals += 1

    def run(self, ctx: Any) -> Any:
        times: dict[str, str] = {}

        def note(step: str) -> None:
            assert ctx.now() == ctx.replay_now()
            times[step] = ctx.now().isoformat(timespec="microseconds")

        note("start")
        yield ctx.schedule_activity("tests.now.work", ["done"])
        note("activity")
        yield ctx.side_effect(lambda: 1)
        note("side effect")
        yield ctx.start_timer(1)
        note("timer")
        yield [ctx.schedule_activity("tests.now.work", ["done"]), ctx.start_timer(1)]
        note("group")
        yield ctx.wait_condition(lambda: self.signals == 1, key="one")
        note("condition")
        yield ctx.wait_condition(lambda: self.signals == 2, key="two", timeout=1)
        note("condition timeout")
        yield ctx.select({"work": ctx.schedule_activity("tests.now.work", ["done"]), "late": ctx.start_timer(60)})
        note("race")
        try:
            once = workflow.ActivityRetryPolicy(max_attempts=1)
            yield ctx.schedule_activity("tests.now.work", ["refused"], retry_policy=once)
        except ActivityFailed:
            note("failure")
        return times
