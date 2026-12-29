"""The workflow behind fixtures/shielded_await.json: it awaits a child of a scope that it has left, in a shield."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import nullcontext
from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import WorkflowCancelled


@workflow.defn(name="tests.shielded-await")
class ShieldedAwait:
    """The shared cases ``late.child.*.*shield``: the scope's body waits in a shield, and then cancels its scope."""

    def run(self, ctx: Any, within: str) -> Generator[Any, Any, Any]:
        def begin(scope: Any) -> Generator[Any, Any, Any]:
            with ctx.cancellation_shield() if within == "own_shield" else nullcontext():
                child = ctx.start_child_workflow("matrix.sleeper", [{"seconds": 600}])
                race = yield ctx.select({"step": child, "first": ctx.start_timer(1)})
            with ctx.cancellation_shield():
                yield ctx.start_timer(4)
            yield scope.cancel("stop")
            if within == "in_shield":
                with ctx.cancellation_shield():
                    yield race.handles["step"].await_result()
            return race.handles["step"]

        def body(_scope: Any = None) -> Generator[Any, Any, Any]:
            step = yield from ctx.cancellation_scope(begin)
            try:
                with ctx.cancellation_shield():
                    yield step.await_result()
            except WorkflowCancelled:
                with ctx.cancellation_shield():
                    yield ctx.schedule_activity("matrix.refund", ["step", 1])
            try:
                yield ctx.start_timer(600)
            except WorkflowCancelled:
                with ctx.cancellation_shield():
                    yield ctx.schedule_activity("matrix.refund", ["run", 1])
                raise

        yield from (ctx.cancellation_scope(body) if within == "outer_shield" else body())
