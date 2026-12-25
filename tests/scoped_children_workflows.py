"""A scope that is cancelled while two children in it run, with no cancellation policy set (.github#1002)."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import CancellationScopeCancelled


@workflow.defn(name="tests.replay.child-that-waits")
class ChildThatWaits:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.start_timer(4)
        return "done"


@workflow.defn(name="tests.replay.scope-with-two-children")
class ScopeWithTwoChildren:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        def body(scope: Any) -> Any:
            children = [ctx.start_child_workflow("tests.replay.child-that-waits") for _ in range(2)]
            yield ctx.select({"children": children, "deadline": ctx.start_timer(1)})
            yield scope.cancel("too late")
            yield ctx.start_timer(60)

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled as cancelled:
            yield ctx.start_timer(1)
            return cancelled.context.reason
