"""The workflow behind the cancelled-group-*.json replay fixtures (sdk-python#633, #639)."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import ActivityFailed, CancellationScopeCancelled


@workflow.defn(name="tests.cancelled-group")
class CancelledGroupWorkflow:
    """Has its scope cancelled by an update around a group or a race, and then goes on."""

    @workflow.update("stop")
    def stop(self) -> None:
        assert self.scope_id is not None
        self.ctx.request_scope_cancellation(self.scope_id, "stop")

    def run(self, ctx: Any, shape: str) -> Any:
        self.ctx = ctx
        self.scope_id: str | None = None

        def step(seconds: int) -> Any:
            return ctx.schedule_activity("tests.step", [seconds])

        def body(scope: Any) -> Generator[Any, Any, None]:
            self.scope_id = scope.scope_id
            timer = ctx.start_timer
            if shape == "open":
                yield ctx.select([step(30), timer(600)])
            elif shape == "finishing":
                yield ctx.select([step(12), timer(600)])
            elif shape == "won-late":
                yield ctx.select([step(6), timer(600)])
            elif shape == "won":
                yield ctx.select([step(1), timer(600)])
                yield timer(300)
            elif shape == "failed":
                try:
                    yield [ctx.schedule_activity("tests.failing", [], retry_policy={"max_attempts": 1}), timer(600)]
                except ActivityFailed:
                    yield timer(300)
            elif shape in {"next-race", "next-group"}:
                # The request arrives here, and the shield leaves it to the next step.
                yield from ctx.cancellation_scope(lambda: (yield timer(6)), shield_parent=True)
                yield ctx.select([step(30), timer(600)]) if shape == "next-race" else [step(30), timer(600)]
            else:
                yield timer(600)

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            if shape == "patched":
                yield ctx.patched("after-the-scope")
            if shape == "update":
                yield [step(0), ctx.start_timer(1)]
            first = yield ctx.select([step(30), ctx.start_timer(4)])
            yield [step(0), ctx.start_timer(1)]
            return f"cancelled, then member {first.index} won"
        return "not cancelled"
