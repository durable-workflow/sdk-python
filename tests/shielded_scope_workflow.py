"""The workflow behind the shielded-scope-*.json replay fixtures (sdk-python#652)."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import CancellationScopeCancelled, WorkflowCancelled


@workflow.defn(name="tests.shielded-scope")
class ShieldedScopeWorkflow:
    """Waits in a scope and a shield, one inside the other, and says what it caught."""

    @workflow.update("stop")
    def stop(self) -> None:
        scope = self.ctx.cancellation_scope_id()
        assert scope is not None
        self.ctx.request_scope_cancellation(scope, "stop")

    def run(self, ctx: Any, shape: str, seconds: int) -> Any:
        self.ctx = ctx
        seen: list[str] = []

        def wait() -> Generator[Any, Any, None]:
            yield ctx.start_timer(seconds)
            seen.append("waited")

        def shielded() -> Generator[Any, Any, None]:
            with ctx.cancellation_shield():
                yield from wait()

        try:
            if shape == "shield in scope":
                yield from ctx.cancellation_scope(shielded)
            else:
                with ctx.cancellation_shield():
                    yield from ctx.cancellation_scope(wait)
            yield ctx.start_timer(3600)
        except CancellationScopeCancelled:
            seen.append("scope cancelled")
            with ctx.cancellation_shield():
                yield ctx.start_timer(1)
        except WorkflowCancelled:
            seen.append("run cancelled")
            with ctx.cancellation_shield():
                yield ctx.start_timer(1)
        return seen
