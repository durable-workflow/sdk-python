"""A task that a real Server hands out while the worker stops (sdk-python#754)."""

from __future__ import annotations

import asyncio
import json
import threading
import time
import uuid
from datetime import datetime
from typing import Any

import httpx
import pytest

from durable_workflow import Client, Worker, WorkflowHandle, activity
from tests.stopping_workflows import LocalWorkWhileAWorkerStops, OrderWhileAWorkerStops


class SlowNetwork(httpx.AsyncBaseTransport):
    """Holds back a poll answer of this kind that brings a task, once ``hold`` is set."""

    def __init__(self, kind: str) -> None:
        self.path = f"/api/worker/{kind}-tasks/poll"
        self.network = httpx.AsyncHTTPTransport()
        self.on_its_way = asyncio.Event()
        self.brought = 0
        self.hold = False

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await self.network.handle_async_request(request)
        if request.url.path == self.path and self.hold and not self.on_its_way.is_set():
            content = await response.aread()
            answer = json.loads(content)
            if answer.get("body", answer).get("task"):
                self.on_its_way.set()
                await asyncio.sleep(0.5)
                self.brought += 1
            plain = {"content-type": response.headers["content-type"]}  # aread() has unpacked it.
            return httpx.Response(response.status_code, headers=plain, content=content)
        return response

    async def aclose(self) -> None:
        await self.network.aclose()


@pytest.mark.parametrize("kind", ["workflow", "activity"])
async def test_a_busy_worker_keeps_no_run_waiting(server_url: str, server_token: str, kind: str) -> None:
    queue = f"py-stopping-{kind}-{uuid.uuid4().hex[:8]}"
    network = SlowNetwork(kind)
    busy, finish = asyncio.Event(), asyncio.Event()

    @activity.defn(name="tests.stopping.greet")
    async def greet() -> int:
        if activity.context().info.workflow_id.endswith("-busy") and not finish.is_set():
            busy.set()
            await finish.wait()
        return activity.context().info.attempt_number

    async with (Client(server_url, token=server_token, namespace="default") as client,
                Client(server_url, token=server_token, namespace="default") as slow):
        await slow._http.aclose()
        slow._http = httpx.AsyncClient(base_url=server_url, transport=network)
        first, second = (Worker(owner, task_queue=queue, workflows=[OrderWhileAWorkerStops], activities=[greet])
                         for owner in (slow, client))
        running = [asyncio.create_task(first.run())]

        async def order(workflow_id: str) -> WorkflowHandle:
            return await client.start_workflow(
                workflow_type=OrderWhileAWorkerStops.__workflow_name__, workflow_id=workflow_id, task_queue=queue)

        try:
            busy_order = await order(f"{queue}-busy")
            await asyncio.wait_for(busy.wait(), 20)
            network.hold = True
            handle = await order(queue)
            await asyncio.wait_for(network.on_its_way.wait(), 20)
            stopping = asyncio.create_task(first.stop())
            await asyncio.sleep(0.1)
            running.append(asyncio.create_task(second.run()))
            assert await handle.result(timeout=10) == 1
            assert not stopping.done()
            finish.set()
            await stopping
            assert await busy_order.result(timeout=20) == 1
        finally:
            finish.set()
            await asyncio.gather(first.stop(), second.stop())
            await asyncio.gather(*running, return_exceptions=True)
        events = [event["event_type"] async for event in handle.iter_history()]
        assert "RepairRequested" not in events
        assert events.count("ActivityStarted") == 1
        assert network.brought == 1, "the held answer didn't reach the worker"


async def test_no_other_worker_starts_a_local_activity_whose_thread_still_runs(
    server_url: str, server_token: str,
) -> None:
    """The stopping worker can't stop the thread. It keeps its registration, so the lease of the task has to end."""
    queue = f"py-stop-thread-{uuid.uuid4().hex[:8]}"
    began: list[float] = []
    thread_ends = threading.Event()

    @activity.defn(name="tests.wait-in-a-thread")
    def wait_in_a_thread() -> str:
        began.append(time.time())
        if len(began) == 1:
            thread_ends.wait(60)
        return "done"

    async with Client(server_url, token=server_token, namespace="default") as client:
        first, second = (
            Worker(client, task_queue=queue, workflows=[LocalWorkWhileAWorkerStops], activities=[wait_in_a_thread],
                   shutdown_timeout=1)
            for _ in range(2)
        )
        lease_ends: list[float] = []
        renewed = asyncio.Event()
        renew = client.heartbeat_workflow_task

        async def renewing(**arguments: Any) -> Any:
            answer = await renew(**arguments)
            lease_ends.append(datetime.fromisoformat(answer["lease_expires_at"].replace("Z", "+00:00")).timestamp())
            renewed.set()
            return answer

        client.heartbeat_workflow_task = renewing  # type: ignore[method-assign]
        running = [asyncio.create_task(first.run())]
        try:
            handle = await client.start_workflow(
                workflow_type="tests.local-work-while-a-worker-stops", workflow_id=queue, task_queue=queue)
            await asyncio.wait_for(renewed.wait(), 20)
            stopping = asyncio.create_task(first.stop())
            running.append(asyncio.create_task(second.run()))
            with pytest.raises(RuntimeError, match="activity thread.*registration remains active"):
                await stopping
            held_until = lease_ends[-1]
            assert await handle.result(timeout=40) == "done"
            assert len(began) == 2
            assert began[1] >= held_until
        finally:
            thread_ends.set()
            await asyncio.gather(second.stop(), return_exceptions=True)
            await asyncio.gather(*running, return_exceptions=True)
