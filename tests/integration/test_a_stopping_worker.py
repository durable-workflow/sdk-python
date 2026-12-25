"""A task that a real Server hands out while the worker stops (sdk-python#754)."""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import httpx
import pytest

from durable_workflow import Client, Worker, activity, workflow


@workflow.defn(name="tests.stopping.order")
class Order:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        return (yield ctx.schedule_activity("tests.stopping.greet", []))


@activity.defn(name="tests.stopping.greet")
async def greet() -> int:
    return activity.context().info.attempt_number


class SlowNetwork(httpx.AsyncBaseTransport):
    """Holds back the first poll answer of this kind that brings a task."""

    def __init__(self, kind: str) -> None:
        self.path = f"/api/worker/{kind}-tasks/poll"
        self.network = httpx.AsyncHTTPTransport()
        self.on_its_way = asyncio.Event()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await self.network.handle_async_request(request)
        if request.url.path == self.path and not self.on_its_way.is_set():
            content = await response.aread()
            answer = json.loads(content)
            if answer.get("body", answer).get("task"):
                self.on_its_way.set()
                await asyncio.sleep(60)
            return httpx.Response(response.status_code, headers=response.headers, content=content)
        return response

    async def aclose(self) -> None:
        await self.network.aclose()


@pytest.mark.parametrize("kind", ["workflow", "activity"])
async def test_the_run_does_not_wait_for_a_lost_task(server_url: str, server_token: str, kind: str) -> None:
    queue = f"py-stopping-{kind}-{uuid.uuid4().hex[:8]}"
    network = SlowNetwork(kind)
    async with (Client(server_url, token=server_token, namespace="default") as client,
                Client(server_url, token=server_token, namespace="default") as slow):
        await slow._http.aclose()
        slow._http = httpx.AsyncClient(base_url=server_url, transport=network)
        first, second = (Worker(owner, task_queue=queue, workflows=[Order], activities=[greet])
                         for owner in (slow, client))
        running = [asyncio.create_task(first.run())]
        try:
            handle = await client.start_workflow(
                workflow_type="tests.stopping.order", workflow_id=queue, task_queue=queue)
            await asyncio.wait_for(network.on_its_way.wait(), 20)
            await asyncio.wait_for(first.stop(), 5)
            running.append(asyncio.create_task(second.run()))
            assert await handle.result(timeout=20) == 1
        finally:
            await asyncio.gather(first.stop(), second.stop())
            await asyncio.gather(*running, return_exceptions=True)
        events = [event["event_type"] async for event in handle.iter_history()]
        assert "RepairRequested" not in events
        assert events.count("ActivityStarted") == 1
