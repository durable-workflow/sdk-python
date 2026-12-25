"""A cleanup with a local activity, in the shield of a cancelled scope (sdk-python#749)."""

from __future__ import annotations

from typing import Any

from durable_workflow import CancellationScopeCancelled, workflow


@workflow.defn(name="tests.replay.local-activity-in-a-cleanup")
class LocalActivityInACleanup:
    """SDK 2.64.0 skipped the refund: it got the scope's cancellation once more."""

    def run(self, ctx: workflow.WorkflowContext, step: str, then: str) -> Any:
        def refund() -> Any:
            if step == "one":
                return ctx.local_activity("refund", ["order-1"])
            return [ctx.local_activity("refund", ["order-1"]), ctx.local_activity("refund", ["order-2"])]

        def body(scope: workflow.CancellationScope) -> Any:
            yield scope.cancel("gave up")
            try:
                yield ctx.start_timer(600)
            except CancellationScopeCancelled:
                with ctx.cancellation_shield():
                    return (yield refund())

        def nested() -> Any:
            return (yield from ctx.cancellation_scope(body))

        try:
            refunded = yield from (ctx.cancellation_scope(nested) if then == "nested" else nested())
        except CancellationScopeCancelled:
            refunded = "skipped"
        if then == "end":
            return refunded
        if then == "local":
            # The same activity as in the cleanup, for another order.
            refunded = [refunded, (yield ctx.local_activity("refund", ["order-9"]))]
        yield ctx.start_timer(12)
        return {"refunded": refunded, "noted": (yield ctx.schedule_activity("note", ["order-1"]))}


@workflow.defn(name="tests.replay.local-activity-and-the-cleanup-time")
class LocalActivityAndTheCleanupTime:
    """The scope's cleanup time is 3 seconds. ``wait`` seconds of it pass before the local activity starts."""

    def run(self, ctx: workflow.WorkflowContext, order: str, wait: int, mixed: bool) -> Any:
        def body(scope: workflow.CancellationScope) -> Any:
            yield scope.cancel("gave up", cleanup_timeout_seconds=3)
            try:
                yield ctx.start_timer(600)
            except CancellationScopeCancelled:
                with ctx.cancellation_shield():
                    if wait:
                        yield ctx.start_timer(wait)
                    refund = ctx.local_activity("refund", [order])
                    if not mixed:
                        return (yield refund)
                    return (yield [refund, ctx.start_timer(1), ctx.schedule_activity("note", [order])])

        refunded = yield from ctx.cancellation_scope(body)
        return {"refunded": refunded, "noted": (yield ctx.schedule_activity("note", [order]))}
