"""A search attribute in front of a local activity in one workflow task (.github#1089)."""

from __future__ import annotations

from typing import Any

from durable_workflow import activity, workflow

RAN: list[str] = []


@activity.defn(name="tests.replay.note")
def note(order: str) -> str:
    RAN.append(order)
    return f"{order} noted"


@workflow.defn(name="tests.replay.step-before-a-local-activity")
class StepBeforeALocalActivity:
    stage = "new"

    def run(self, ctx: Any, order: str) -> Any:
        yield ctx.upsert_search_attributes({"Stage": self.stage})
        noted = yield ctx.local_activity("tests.replay.note", [order])
        yield ctx.upsert_memo({"noted": noted})
        return (yield ctx.local_activity("tests.replay.note", [f"{order} again"]))


@workflow.defn(name="tests.replay.step-before-a-local-activity")
class WithAStageThatIsTooLong(StepBeforeALocalActivity):
    stage = "é" * 1025
