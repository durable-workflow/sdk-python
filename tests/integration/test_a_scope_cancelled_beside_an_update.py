"""The workflow cancels its own scope in a task that also answers an update."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity
from tests.own_scope_workflow import CancelsItsScope


@asynccontextmanager
async def serving(client: Client, queue: str, cache: int) -> AsyncIterator[None]:
    worker = Worker(client, task_queue=queue, workflows=[CancelsItsScope], activities=[step], poll_timeout=1,
                    sticky_cache_capacity=cache)
    task = asyncio.create_task(worker.run())
    try:
        yield
    finally:
        await worker.stop()
        await asyncio.gather(task, return_exceptions=True)


@activity.defn(name="step")
def step(name: str) -> str:
    return name


@pytest.mark.parametrize("cache", [0, 100])
@pytest.mark.parametrize("then", ["wait", "scope", "local", "handler"])
async def test_the_run_goes_on(server_url: str, server_token: str, then: str, cache: int) -> None:
    queue = f"py-own-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle = await client.start_workflow(
            workflow_type="cancels-its-scope", workflow_id=queue, task_queue=queue, input=[then])
        async with serving(client, queue, cache):
            await asyncio.sleep(1)
            if then == "handler":
                await client.update_workflow(queue, "ask", args=[1])
                assert await handle.result(timeout=15) == ["after", 1]
                return
        # The task that the timer begins answers the update, too.
        await client.update_workflow(queue, "ask", args=[1], wait_for="accepted")
        await asyncio.sleep(2)
        async with serving(client, queue, cache):
            assert await handle.result(timeout=15) == ["after", 1]


async def test_corrected_code_opens_no_second_scope(
    server_url: str, server_token: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first worker ends after it recorded the workflow's request, and before it opened the next scope."""
    queue = f"py-own-{uuid.uuid4().hex[:8]}"
    opened = Client.open_cancellation_scope_on_claim
    reached = asyncio.Event()

    async def only_one(self: Client, **request: Any) -> Any:
        if request["sequence"] > 2:
            reached.set()
            await asyncio.sleep(600)
        return await opened(self, **request)

    async with Client(server_url, token=server_token, namespace="default") as client:
        handle = await client.start_workflow(
            workflow_type="cancels-its-scope", workflow_id=queue, task_queue=queue, input=["scope"])
        async with serving(client, queue, 0):
            await asyncio.sleep(1)
        await client.update_workflow(queue, "ask", args=[1], wait_for="accepted")
        await asyncio.sleep(2)
        monkeypatch.setattr(Client, "open_cancellation_scope_on_claim", only_one)
        first = Worker(client, task_queue=queue, workflows=[CancelsItsScope], activities=[step], poll_timeout=1)
        running = asyncio.create_task(first.run())
        await asyncio.wait_for(reached.wait(), 15)
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        monkeypatch.setattr(Client, "open_cancellation_scope_on_claim", opened)
        monkeypatch.setattr(CancelsItsScope, "corrected", True)
        async with serving(client, queue, 0):
            try:
                assert await handle.result(timeout=90) == ["after", 1]
            finally:
                events = (await client.get_history(queue, handle.run_id))["events"]
                print("KINDS", [event["event_type"] for event in events])
