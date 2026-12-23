"""Workflows that take the steps which payload protection doesn't cover.

``fixtures/protection-turned-on.json`` and ``fixtures/protection-turned-on-stream.json`` are runs of
them that began without protection.
"""

from __future__ import annotations

from typing import Any

from durable_workflow import CancellationScopeCancelled, workflow
from durable_workflow.errors import NexusOperationFailed
from durable_workflow.workflow import WorkflowStreamAppendItem

CUSTOMER = "Ada Lovelace"


def local(ctx: Any) -> Any:
    return ctx.local_activity("charge", [CUSTOMER])


def signal(ctx: Any) -> Any:
    return ctx.signal_external_workflow("other", "paid", [CUSTOMER])


def nexus(ctx: Any) -> Any:
    return ctx.call_nexus_service("billing", "invoices", "create", [CUSTOMER])


def stream(ctx: Any) -> Any:
    return ctx.append_workflow_stream("out", [WorkflowStreamAppendItem(payload=CUSTOMER)])


@workflow.defn(name="begun-without-protection")
class BegunWithoutProtection:
    """Took each step that protection doesn't cover, and then waits for a signal."""

    def __init__(self) -> None:
        self.v: bool | None = None

    @workflow.signal("go")
    def go(self) -> None:
        self.v = True

    def run(self, ctx, then=None):  # type: ignore[no-untyped-def]
        got = [(yield local(ctx)), (yield signal(ctx)).outcome]
        try:
            yield nexus(ctx)
        except NexusOperationFailed:
            got.append("no endpoint")
        yield stream(ctx)
        yield ctx.close_workflow_stream("out")
        yield ctx.side_effect(lambda: CUSTOMER)
        yield ctx.get_version("c", 1, 2)
        yield ctx.upsert_memo({"m": 1})
        yield [ctx.schedule_activity("charge", ["b"]), ctx.start_timer(1)]

        def body(scope: Any):  # type: ignore[no-untyped-def]
            yield scope.cancel(CUSTOMER)
            yield ctx.start_timer(300)

        try:
            yield from ctx.cancellation_scope(body)
        except CancellationScopeCancelled:
            got.append("scope cancelled")
        yield ctx.wait_condition(lambda: self.v is not None, key="signal")
        if then is not None:
            yield {"local": local, "signal": signal, "nexus": nexus, "stream": stream}[then](ctx)
        return got


@workflow.defn(name="read-without-protection")
class ReadWithoutProtection:
    """Read two messages from a stream, one of them after a wait, and then waits for a signal."""

    def __init__(self) -> None:
        self.v: bool | None = None

    @workflow.signal("go")
    def go(self) -> None:
        self.v = True

    def run(self, ctx, read_again=False):  # type: ignore[no-untyped-def]
        try:
            messages = ctx.message_stream("in")
            got = [(yield from messages.receive_one()).arguments]
            yield ctx.start_timer(1)
            got.append((yield from messages.receive_one()).arguments)
            yield ctx.wait_condition(lambda: self.v is not None, key="signal")
            if read_again:
                got.append((yield from messages.receive_one()).arguments)
            return got
        except Exception:
            return "the workflow's code got the error"
