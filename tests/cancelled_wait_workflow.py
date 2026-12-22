"""The workflow behind the cancelled-wait-*.json replay fixtures (sdk-python#626, #627, #629)."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any

from durable_workflow import workflow
from durable_workflow.errors import CancellationScopeCancelled, WorkflowCancelled


@workflow.defn(name="tests.cancelled-wait")
class CancelledWaitWorkflow:
    """Waits until the run or its scope is cancelled, and names the step that raised."""

    @workflow.signal("go")
    def go(self) -> None:
        """Wakes the wait. Its condition stays false."""

    @workflow.update("stop")
    def stop(self) -> None:
        scope = self.ctx.cancellation_scope_id()
        assert scope is not None
        self.ctx.request_scope_cancellation(scope, "stop")

    def run(self, ctx: Any, shape: str, scoped: bool) -> Any:
        self.ctx = ctx
        step = "none"

        def held() -> Any:
            return ctx.wait_condition(lambda: True, key="held")

        def body() -> Generator[Any, Any, None]:
            nonlocal step
            if shape != "woken":
                step = "held"
                yield held()
            step = "next"
            if shape == "timer":
                yield ctx.start_timer(3600)
            else:
                yield ctx.wait_condition(lambda: False, key="next", timeout=3600)

        try:
            if shape == "after scope":
                yield from ctx.cancellation_scope(held_last(ctx, held))
                step = "next"
                yield ctx.start_timer(3600)
            elif scoped:
                yield from ctx.cancellation_scope(body)
            else:
                yield from body()
        except CancellationScopeCancelled:
            return f"scope cancelled at {step}"
        except WorkflowCancelled:
            if shape == "cleanup":
                with ctx.cancellation_shield():
                    yield ctx.start_timer(2 if step == "held" else 3)
            return f"run cancelled at {step}"
        return "not cancelled"


def held_last(ctx: Any, held: Any) -> Any:
    def body() -> Generator[Any, Any, None]:
        yield ctx.start_timer(1)
        yield held()

    return body
