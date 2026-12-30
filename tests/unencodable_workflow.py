"""A workflow that goes on after an argument that can't be encoded."""

from __future__ import annotations

from contextlib import suppress
from typing import Any

from durable_workflow import workflow


@workflow.defn(name="tests.replay.argument-nested-too-deeply")
class ArgumentNestedTooDeeply:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        order: Any = "order-1"
        for _ in range(1025):
            order = {"of": order}
        with suppress(RecursionError, ValueError):
            yield ctx.schedule_activity("charge", [order])
        return (yield ctx.schedule_activity("charge", []))
