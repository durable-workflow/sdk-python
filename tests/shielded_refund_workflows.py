"""A shield in a scope that the workflow cancels: its steps finish first (sdk-python#756)."""

from __future__ import annotations

import asyncio
from typing import Any

from durable_workflow import activity, workflow
from durable_workflow.errors import CancellationScopeCancelled


@activity.defn(name="tests.replay.slow-refund")
async def slow_refund(order: str) -> str:
    await asyncio.sleep(3)
    return f"refunded {order}"


@workflow.defn(name="tests.replay.refunds-in-a-shield")
class RefundsInAShield:
    def run(self, ctx: workflow.WorkflowContext, cleanup_time: int) -> Any:
        seen: list[str] = []

        def body(scope: Any) -> Any:
            yield scope.cancel("stop", cleanup_timeout_seconds=cleanup_time)
            with ctx.cancellation_shield():
                seen.append((yield ctx.schedule_activity("tests.replay.slow-refund", ["order-1"])))
                yield ctx.start_timer(1)
                seen.append((yield ctx.schedule_activity("tests.replay.slow-refund", ["order-2"])))
            yield ctx.start_timer(600)
            seen.append("not cancelled")

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            seen.append("scope cancelled")
        yield ctx.start_timer(1)
        return seen
