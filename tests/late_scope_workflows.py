"""Workflows that cancel a scope of their own, for deliveries after the scope's cleanup time."""

from __future__ import annotations

from collections.abc import Callable, Generator
from typing import Any

from durable_workflow import CancellationScopeCancelled, ScopedCancellationContext, workflow


def _cancelled_scope(
    ctx: workflow.WorkflowContext, seconds: int | None, cleanup: Callable[[ScopedCancellationContext], Any],
) -> Generator[Any, Any, Any]:
    def body(scope: workflow.CancellationScope) -> Any:
        yield scope.cancel("gave up", cleanup_timeout_seconds=seconds)
        try:
            yield ctx.start_timer(600)
        except CancellationScopeCancelled as error:
            context = error.context
            assert isinstance(context, ScopedCancellationContext)
            left = context.remaining()
            with ctx.cancellation_shield():
                yield cleanup(context)
            return left

    return (yield from ctx.cancellation_scope(body))


@workflow.defn(name="tests.replay.scope-cancelled-late")
class ScopeCancelledLate:
    """Cleans up in the scope for a second, and goes on after the scope."""

    def run(self, ctx: workflow.WorkflowContext, order: str, seconds: int | None = None) -> Any:
        left = yield from _cancelled_scope(ctx, seconds, lambda context: ctx.start_timer(1))
        noted = yield ctx.schedule_activity("note", [order])
        return {"left": left, "noted": noted}


@workflow.defn(name="tests.replay.timer-for-the-rest-of-the-cleanup")
class TimerForTheRestOfTheCleanup:
    """Starts a timer with half of the time that the cleanup has left."""

    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        left = yield from _cancelled_scope(ctx, 20, lambda context: ctx.start_timer(int(context.remaining() / 2)))
        noted = yield ctx.schedule_activity("note", [order])
        return {"left": left, "noted": noted}


@workflow.defn(name="tests.replay.cleanup-longer-than-its-time")
class CleanupLongerThanItsTime:
    """Its cleanup timer ends after the cleanup time of the scope."""

    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        left = yield from _cancelled_scope(ctx, 5, lambda context: ctx.start_timer(8))
        noted = yield ctx.schedule_activity("note", [order])
        return {"left": left, "noted": noted}
