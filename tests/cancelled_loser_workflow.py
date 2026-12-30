"""A workflow that cancels the loser of a race after a condition with a time limit, and then runs a local activity."""

from __future__ import annotations

from typing import Any

from durable_workflow import activity, workflow


@activity.defn(name="tests.charge")
async def charge() -> str:
    return "charged"


@workflow.defn(name="tests.cancelled-loser")
class CancelledLoserWorkflow:
    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("go")
    def go(self) -> None:
        self.ready = True

    def run(self, ctx: Any) -> Any:
        race = yield ctx.select([ctx.schedule_activity("tests.idle", [], queue="nobody"), ctx.start_timer(1)])
        yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=60)
        yield race.handles[0].cancel()
        return (yield ctx.local_activity("tests.charge", []))
