"""The workflow behind step-after-scope-delivery.json (.github#916)."""

from __future__ import annotations

from collections.abc import Generator
from typing import Any

from durable_workflow import CancellationScopeCancelled, workflow


@workflow.defn(name="tests.step-after-scope-delivery")
class StepAfterScopeWorkflow:
    """Goes on in a scope after the scope's cancellation arrived there."""

    def run(self, ctx: Any) -> Generator[Any, Any, str]:
        def body() -> Generator[Any, Any, None]:
            for step in (22, 23):
                try:
                    yield ctx.schedule_activity(
                        "step", [{"x": step, "fail": False}], queue="late-7957286-work",
                        start_to_close_timeout=180, schedule_to_close_timeout=300, cancellation_policy="try_cancel",
                    )
                except CancellationScopeCancelled:
                    continue

        yield from ctx.cancellation_scope(body)
        yield ctx.start_timer(4)
        return "done"
