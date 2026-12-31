"""A workflow passes on values that are too large to go inline: to a child, to another run and to its next run."""

from __future__ import annotations

import asyncio
import uuid

import pytest

from durable_workflow import Client, Worker, workflow

LARGE = "x" * 3_000_000


@workflow.defn(name="it.large.child")
class Child:
    def run(self, ctx: workflow.WorkflowContext, text: str) -> int:
        return len(text)


@workflow.defn(name="it.large.waits")
class Waits:
    def __init__(self) -> None:
        self.size = 0

    @workflow.signal("text")
    def text(self, text: str) -> None:
        self.size = len(text)

    def run(self, ctx: workflow.WorkflowContext) -> workflow.WorkflowGenerator:
        yield ctx.wait_condition(lambda: self.size > 0)
        return self.size


@workflow.defn(name="it.large.sends")
class Sends:
    def run(self, ctx: workflow.WorkflowContext, to: str, child: int = 0, text: str = "") -> workflow.WorkflowGenerator:
        if text:
            return [child, len(text)]
        child = yield ctx.start_child_workflow("it.large.child", [LARGE])
        yield ctx.signal_external_workflow(to, "text", [LARGE])
        return ctx.continue_as_new(to, child, LARGE)


@pytest.mark.parametrize("cache", [0, 10])
async def test_a_workflow_passes_on_what_only_the_storage_takes(server_url: str, server_token: str, cache: int) -> None:
    name = f"large-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as admin:
        await admin.create_namespace(name, retention_days=1)
        await admin.set_namespace_external_storage(name, driver="local", config={"uri": f"file:///tmp/dw-{name}"})
    async with Client(server_url, token=server_token, namespace=name) as client:
        waits = await client.start_workflow(workflow_type="it.large.waits", workflow_id=f"{name}-waits", task_queue="q")
        sends = await client.start_workflow(
            workflow_type="it.large.sends", workflow_id=f"{name}-sends", task_queue="q",
            input=[f"{name}-waits"],
        )
        worker = Worker(client, task_queue="q", workflows=[Child, Waits, Sends], sticky_cache_capacity=cache)
        running = asyncio.create_task(worker.run())
        try:
            assert await client.get_result(sends, timeout=40) == [len(LARGE)] * 2
            assert await client.get_result(waits, timeout=40) == len(LARGE)
        finally:
            await worker.stop()
            await running
