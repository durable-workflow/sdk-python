"""Workflows of the replay corpus that return the time."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.workflow import WorkflowContext


def clock_text(ctx: WorkflowContext) -> str:
    return ctx.replay_now().isoformat(timespec="microseconds")


@workflow.defn(name="tests.replay.business-clock-selection")
class SelectionBusinessClockWorkflow:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        selected = yield ctx.select({
            "first": ctx.schedule_activity("golden.activity-one", []),
            "second": ctx.schedule_activity("golden.activity-two", []),
        })
        observed = clock_text(ctx)
        self.selection = {
            "winner": selected.key,
            "portable": observed,
            "unchanged_prefix": observed == clock_text(ctx),
        }
        return self.selection

    @workflow.query("selection")
    def query_selection(self) -> dict[str, Any]:
        return {**self.selection, "callback": clock_text(self.ctx)}


@workflow.defn(name="tests.condition-resolution-clock")
class ResolutionClockProbe:
    """Persists the first execution's read after a marked wait in the next command (server#1424)."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self, outcome: str = "ok") -> None:
        if outcome == "raise":
            raise RuntimeError("approval handler failed")
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.schedule_activity("clock.first", [])
        before = clock_text(ctx)
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        after = clock_text(ctx)
        repeated = clock_text(ctx) == after
        yield ctx.schedule_activity("clock.echo", [before, after])
        return {"before": before, "after": after, "repeated": repeated}


@workflow.defn(name="tests.condition-resolution-clock-selection")
class SelectionThenWait:
    """After a marked wait, only awaits a selection loser authored before it (server#1424)."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("approve")
    def approve(self, outcome: str = "ok") -> None:
        self.ready = True

    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        selected = yield ctx.select({
            "slow": ctx.schedule_activity("slow-activity", []),
            "fast": ctx.schedule_activity("fast-activity", []),
        })
        yield ctx.wait_condition(lambda: self.ready, key="approval")
        after = clock_text(ctx)
        slow = yield selected.handles["slow"].await_result()
        return {"after": after, "slow": slow}
