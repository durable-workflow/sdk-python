"""A saga in a cancellation scope that waits when the cancellation comes (sdk-python#758)."""

from __future__ import annotations

import asyncio
from typing import Any

from durable_workflow import activity, workflow
from durable_workflow.errors import CancellationScopeCancelled, SagaCompensationFailed, WorkflowCancelled


@activity.defn(name="tests.replay.book")
async def book(step: str, seconds: int = 0) -> str:
    await asyncio.sleep(seconds)
    return step


@workflow.defn(name="tests.replay.saga-in-a-scope")
class SagaInAScope:
    """Books a room and a car, waits, and is cancelled. ``where`` is ``scope``, ``nested`` or ``root``.

    With ``fails`` the saga fails instead of waiting, and each undo step takes a while.
    """

    def __init__(self) -> None:
        self.seen: list[str] = []

    @workflow.update("stop")
    def stop(self) -> None:
        self.ctx.request_scope_cancellation(self.scope_id, "stop")

    def run(self, ctx: workflow.WorkflowContext, where: str, fails: bool = False) -> Any:
        self.ctx = ctx

        def forward(saga: Any) -> Any:
            for step in ("room", "car"):
                self.seen.append((yield ctx.schedule_activity("tests.replay.book", [step])))
                saga.add_compensation("tests.replay.book", [f"undo {step}", *([3] if fails else [])])
            if fails:
                raise ValueError("no flight")
            yield ctx.start_timer(600)

        def body(scope: Any) -> Any:
            self.scope_id = scope.scope_id
            if where == "nested":
                yield from ctx.cancellation_scope(lambda _scope: ctx.saga().run(forward))
            else:
                yield from ctx.saga().run(forward)

        try:
            if where == "root":
                yield from ctx.saga().run(forward)
            else:
                yield from ctx.cancellation_scope(body)
        except (WorkflowCancelled, SagaCompensationFailed, ValueError) as error:
            self.seen.append(type(error).__name__)
            with ctx.cancellation_shield():
                self.seen.append((yield ctx.schedule_activity("tests.replay.book", ["report"])))
                yield ctx.start_timer(6)
            if not isinstance(error, CancellationScopeCancelled | SagaCompensationFailed | ValueError):
                raise
        return self.seen
