"""A workflow that cancels the loser of a race right before a condition, a local activity and a scope."""

from __future__ import annotations

from typing import Any

from durable_workflow import activity, workflow


@activity.defn(name="tests.charge")
async def charge() -> str:
    return "charged"


@workflow.defn(name="tests.steps-before")
class StepsBeforeWorkflow:
    def run(self, ctx: Any) -> Any:
        def race() -> Any:
            return ctx.select([ctx.schedule_activity("tests.idle", [], queue="nobody"), ctx.start_timer(1)])

        # This loser stays open. With no open step at all, the Server would hand out another task by itself.
        yield race()
        first = yield race()
        yield first.handles[0].cancel()
        yield ctx.wait_condition(lambda: True, key="ready", timeout=60)
        charged = yield ctx.local_activity("tests.charge", [])
        second = yield race()
        yield second.handles[0].cancel()

        def body() -> Any:
            yield ctx.start_timer(1)
            return charged

        return (yield from ctx.cancellation_scope(body))
