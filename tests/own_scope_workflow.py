"""A workflow that cancels its own scope and goes on."""

from __future__ import annotations

import contextlib
from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import CancellationScopeCancelled


@workflow.defn(name="cancels-its-scope")
class CancelsItsScope:
    """``then`` says what comes behind ``cancel()``, before the workflow waits for its next step."""

    corrected = False

    def __init__(self) -> None:
        self.asked = 0
        self.scopes: list[str] = []
        self.named: dict[str, str] = {}

    @workflow.update("ask")
    def ask(self, value: int) -> int:
        self.asked += value
        for scope_id in reversed(self.scopes):
            self.ctx.request_scope_cancellation(scope_id, "asked")
        return self.asked

    @workflow.update("cancel")
    def cancel(self, which: str) -> str:
        self.ctx.request_scope_cancellation(self.named[which], "stop")
        return "asked"

    def run(self, ctx: workflow.WorkflowContext, then: str) -> Any:
        self.ctx = ctx
        def cancelled(scope: workflow.CancellationScope) -> Any:
            yield scope.cancel("stop")
            if then == "wait":
                yield ctx.start_timer(60)

        def second(_scope: workflow.CancellationScope) -> Any:
            return (yield ctx.schedule_activity("step", ["after"]))

        def waits(scope: workflow.CancellationScope) -> Any:
            self.scopes.append(scope.scope_id)
            if len(self.scopes) == 1:
                yield from ctx.cancellation_scope(waits)
            yield ctx.start_timer(60)

        def leaves_a_child(scope: workflow.CancellationScope) -> Any:
            self.named["inner"] = scope.scope_id
            child = ctx.start_child_workflow(
                "slow", [60], task_queue=f"{ctx.workflow_id}-child", cancellation_policy="wait_cancellation_completed")
            yield ctx.select([child, ctx.start_timer(1)])
            with ctx.cancellation_shield():
                yield ctx.start_timer(3)
            yield ctx.start_timer(60)

        def around(scope: workflow.CancellationScope) -> Any:
            self.named["outer"] = scope.scope_id
            try:
                yield from ctx.cancellation_scope(leaves_a_child)
            except CancellationScopeCancelled:
                yield ctx.start_timer(60)

        if then == "child":
            with contextlib.suppress(CancellationScopeCancelled):
                yield from ctx.cancellation_scope(around)
            return [(yield ctx.schedule_activity("step", ["after"])), self.asked]
        if then == "handler":
            try:
                yield from ctx.cancellation_scope(waits)
            except CancellationScopeCancelled:
                self.scopes.clear()
            return [(yield ctx.schedule_activity("step", ["after"])), self.asked]
        yield ctx.start_timer(2)
        with contextlib.suppress(CancellationScopeCancelled):
            yield from ctx.cancellation_scope(cancelled)
        if then == "scope" and not self.corrected:
            return [(yield from ctx.cancellation_scope(second)), self.asked]
        if then == "local":
            yield ctx.local_activity("step", ["local"])
        return [(yield ctx.schedule_activity("step", ["after"])), self.asked]
