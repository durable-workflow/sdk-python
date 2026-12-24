"""Workflows with names that the Server doesn't record as they are written."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow


@workflow.defn(name="tests.replay.space-around-a-name")
class SpaceAroundAName:
    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        return (yield ctx.schedule_activity(" charge ", [order]))


@workflow.defn(name="tests.replay.caught-names")
class CaughtNames:
    """Catches the error of each kind of name and goes on."""

    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        errors = []
        for step in (
            lambda: ctx.schedule_activity("charge ", [order]),
            lambda: ctx.start_child_workflow(""),
            lambda: ctx.patched(" fast"),
            lambda: ctx.wait_condition(lambda: True, key=" paid"),
            lambda: ctx.call_nexus_service("payments", "refunds", " "),
            lambda: ctx.signal_external_workflow(order, "go "),
            lambda: ctx.upsert_search_attributes({"stage": {}}),
        ):
            try:
                yield step()
            except ValueError as error:
                errors.append(str(error))
        charged = yield ctx.schedule_activity("charge", [order])
        yield ctx.start_timer(1)
        return {"errors": errors, "charged": charged}
