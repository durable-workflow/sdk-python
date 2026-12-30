"""A cancelled run that refunds two payments with a group of local activities.

``fixtures/local-groups-run.json`` and ``fixtures/local-groups-scope.json`` are recorded runs of it.
In the first, the Server admitted each refund before it ran. The second refund ended before the first.
"""

from __future__ import annotations

import time
from collections.abc import Generator
from typing import Any

from durable_workflow import CancellationScopeCancelled, activity, workflow
from durable_workflow.errors import WorkflowCancelled


@activity.defn(name="refund")
def refund(payment: str, seconds: float) -> str:
    time.sleep(seconds)
    return f"refunded {payment}"


@workflow.defn(name="refund-two")
class RefundTwo:
    def run(self, ctx, in_scope):  # type: ignore[no-untyped-def]
        def wait(_scope=None):  # type: ignore[no-untyped-def]
            try:
                yield ctx.start_timer(600)
            except (WorkflowCancelled, CancellationScopeCancelled):
                with ctx.cancellation_shield():
                    refunds = yield [
                        ctx.local_activity("refund", ["first", 1]),
                        ctx.local_activity("refund", ["second", 0]),
                    ]
                    yield ctx.side_effect(lambda: refunds)
                    yield ctx.start_timer(1)
                raise

        yield from ctx.cancellation_scope(wait) if in_scope else wait()


@workflow.defn(name="tests.local-and-other-steps")
class LocalAndOtherSteps:
    def run(self, ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
        alone = yield ctx.local_activity("refund", ["alone", 0])
        listed = yield [ctx.local_activity("refund", ["listed", 0]), ctx.start_timer(1)]
        waited = yield ctx.local_activity("refund", ["waited", 0], cancellation_policy="wait_cancellation_completed")
        return [alone, listed, waited]
