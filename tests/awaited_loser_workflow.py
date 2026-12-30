"""A workflow that leaves a scope and then awaits the member that lost a race in it."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import CancellationScopeCancelled


@workflow.defn(name="tests.awaited-loser")
class AwaitedLoserWorkflow:
    @workflow.update("cancel")
    def cancel(self) -> str:
        self.ctx.request_scope_cancellation(self.scope.scope_id, "stop")
        return "asked"

    def run(self, ctx: Any, case: str) -> Any:
        self.ctx = ctx
        # A race that is decided at once doesn't start its loser.
        decided = case.startswith("decided")

        def race(scope: Any) -> Any:
            self.scope = scope
            winner = ctx.wait_condition(lambda: True, key="now") if decided else ctx.start_timer(1)
            loser = ctx.start_timer(1) if case == "decided" else ctx.wait_condition(lambda: False, key="never")
            return (yield ctx.select([winner, loser]))

        ended = yield from ctx.cancellation_scope(race)
        if case in ("itself", "decided-itself"):
            yield self.scope.cancel("stop")
        try:
            yield ended.handles[1].await_result()
        except CancellationScopeCancelled as cancelled:
            assert cancelled.context is not None
            yield ctx.start_timer(1)
            return cancelled.context.reason
        return "ended"
