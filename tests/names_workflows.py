"""Workflows with names that the Server doesn't record as they are written."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow


@workflow.defn(name="tests.replay.space-around-a-name")
class SpaceAroundAName:
    """The recorded run stood still at " charge ". This is the corrected code."""

    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        return (yield ctx.schedule_activity("charge", [order]))


@workflow.defn(name="tests.replay.patch-with-a-space")
class PatchWithASpace:
    """The run began before the patch."""

    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        charged = "nothing"
        if not (yield ctx.patched("no charge ")):
            charged = yield ctx.schedule_activity("charge", [order])
        yield ctx.start_timer(10)
        return {"charged": charged}


@workflow.defn(name="tests.replay.caught-name")
class CaughtName:
    """Tries to go on after a name that is refused."""

    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        charged = yield ctx.schedule_activity("charge", [order])
        try:
            yield ctx.schedule_activity("ship ", [order])
        except Exception:
            yield ctx.schedule_activity("charge", ["another order"])
        return charged
