"""A run that needs a worker again while one stops (sdk-python#754)."""

from __future__ import annotations

from typing import Any

from durable_workflow import workflow


@workflow.defn(name="tests.replay.order-while-a-worker-stops")
class OrderWhileAWorkerStops:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        return (yield ctx.schedule_activity("tests.stopping.greet", []))


@workflow.defn(name="tests.local-work-while-a-worker-stops")
class LocalWorkWhileAWorkerStops:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        return (yield ctx.local_activity("tests.wait-in-a-thread", []))
