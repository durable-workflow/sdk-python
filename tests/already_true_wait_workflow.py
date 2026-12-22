"""The workflow behind the already-true-wait-*.json replay fixtures (sdk-python#622)."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow


@workflow.defn(name="tests.already-true-wait")
class AlreadyTrueWaitWorkflow:
    """Two waits with one predicate source and no key. The first already holds when the code reaches it."""

    def __init__(self) -> None:
        self.n = 1

    @workflow.signal("go")
    def go(self) -> None:
        self.n += 1

    def run(self, ctx: Any, o: dict[str, Any]) -> Any:
        r = "shipped"
        above = lambda b: lambda: self.n > b  # noqa: E731
        if not (yield ctx.wait_condition(above(0), key=o["key"], timeout=o["t"])):
            yield ctx.schedule_activity("wt.refund", [])
            r = "refunded"
        elif not (yield ctx.wait_condition(above(1), key=o["key"], timeout=o["t"])):
            r = "late"
        yield ctx.schedule_activity("wt.note", [r])
        yield ctx.wait_condition(lambda: self.n > 5, key="end", timeout=o["end"])
        return r
