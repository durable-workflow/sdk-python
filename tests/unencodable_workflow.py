"""Workflows that go on after a call that the SDK refuses."""

from __future__ import annotations

from contextlib import suppress
from typing import Any

from durable_workflow import WorkflowStreamAppendItem, workflow
from durable_workflow.errors import ActivityFailed


@workflow.defn(name="tests.replay.argument-nested-too-deeply")
class ArgumentNestedTooDeeply:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        order: Any = "order-1"
        for _ in range(1025):
            order = {"of": order}
        with suppress(RecursionError, ValueError):
            yield ctx.schedule_activity("charge", [order])
        return (yield ctx.schedule_activity("charge", []))


@workflow.defn(name="tests.replay.stream-item-without-a-payload")
class StreamItemWithoutAPayload:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        with suppress(TypeError):
            yield ctx.append_workflow_stream("orders", [WorkflowStreamAppendItem(payload=object())])
        return (yield ctx.schedule_activity("charge", []))


@workflow.defn(name="tests.replay.abandoned-without-a-limit")
class AbandonedWithoutALimit:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        with suppress(ValueError):
            yield ctx.schedule_activity("charge", ["first"], cancellation_policy="abandon")
        return (yield ctx.schedule_activity("charge", ["second"]))


@workflow.defn(name="tests.replay.heartbeats-too-large")
class HeartbeatsTooLarge:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        try:
            yield ctx.local_activity("copy", [])
        except ActivityFailed as error:
            return error.exception_type


@workflow.defn(name="tests.replay.result-too-large")
class ResultTooLarge(HeartbeatsTooLarge):
    pass
