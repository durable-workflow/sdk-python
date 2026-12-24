"""A cancelled run that refunds two payments with a group of local activities.

``fixtures/local-groups-run.json`` and ``fixtures/local-groups-scope.json`` are runs of it by a
worker with prepared local activities. The second refund ended before the first.
"""

from __future__ import annotations

import time

from durable_workflow import CancellationScopeCancelled, activity, workflow
from durable_workflow.errors import WorkflowCancelled


@activity.defn(name="refund")
def refund(payment: str, seconds: float) -> str:
    time.sleep(seconds)
    return f"refunded {payment}"


@workflow.defn(name="refund-two")
class RefundTwo:
    def run(self, ctx, in_scope):  # type: ignore[no-untyped-def]
        def wait(_scope):  # type: ignore[no-untyped-def]
            yield ctx.start_timer(600)

        try:
            if in_scope:
                yield from ctx.cancellation_scope(wait)
            else:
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
