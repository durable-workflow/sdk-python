"""Workflows that leave a step open in a cancellation scope, cancel the scope from outside, and go on."""

from __future__ import annotations

from typing import Any

from durable_workflow import CancellationPolicy, workflow
from durable_workflow.errors import WorkflowCancelled


@workflow.defn(name="late")
class Late:
    def run(self, ctx: workflow.WorkflowContext, seconds: int) -> Any:
        if seconds < 0:
            raise ValueError("late")
        yield ctx.start_timer(seconds)
        return "late"


@workflow.defn(name="slow")
class SlowToStop:
    """Takes four seconds to clean up when it's cancelled."""

    def run(self, ctx: workflow.WorkflowContext, seconds: int) -> Any:
        try:
            yield ctx.start_timer(seconds)
        except WorkflowCancelled:
            with ctx.cancellation_shield():
                yield ctx.start_timer(4)
            raise
        return "late"


@workflow.defn(name="leaves-a-step-open")
class LeavesAStepOpen:
    """``left`` says how the step was left open, and ``then`` what the workflow does after ``cancel()``."""

    def run(self, ctx: workflow.WorkflowContext, left: str, kind: str, then: str) -> Any:
        def late(seconds: int) -> Any:
            if kind == "child" or seconds < 0:
                return ctx.start_child_workflow("late", [seconds])
            if kind == "slow":
                return ctx.start_child_workflow(
                    "slow", [seconds], cancellation_policy=CancellationPolicy.WAIT_CANCELLATION_COMPLETED)
            return ctx.schedule_activity("late", [])

        def body(scope: workflow.CancellationScope) -> Any:
            if left == "race":
                race = yield ctx.select({"open": late(6 if then == "shield" else 20), "quick": ctx.start_timer(1)})
                return scope, race.handles["open"]
            try:
                yield ctx.parallel([late(-1), late(20)], on_failure="propagate")
            except Exception:
                return scope, None
            raise AssertionError("the list didn't fail")

        scope, handle = yield from ctx.cancellation_scope(body)
        if then == "shield":
            with ctx.cancellation_shield():
                yield ctx.start_timer(3)
                return (yield handle)
        yield scope.cancel("stop")
        if then == "fail":
            raise ValueError("no")
        if then == "end":
            return "ended"
        yield ctx.schedule_activity("after", [0 if kind == "slow" else 3])
        if then == "await":
            try:
                return (yield handle)
            except WorkflowCancelled:
                return "cancelled"
        return "ended"
