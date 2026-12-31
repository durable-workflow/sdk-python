"""A task whose poll answer got lost, before a Server that can't be reached for a moment (sdk-python#824)."""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import httpx
import pytest

from durable_workflow import Client, Worker, activity, workflow


@workflow.defn(name="tests.lost-poll-answer")
class Order:
    def __init__(self) -> None:
        self.state = "open"

    @workflow.query("state")
    def read(self) -> str:
        return self.state

    def run(self, ctx: workflow.WorkflowContext) -> workflow.WorkflowGenerator:
        self.state = yield ctx.schedule_activity("tests.lost-poll-answer.charge", [])
        return self.state


@pytest.mark.parametrize("kind", ["workflow", "activity", "query"])
async def test_the_worker_gets_the_task_with_its_next_poll(
    server_url: str, server_token: str, kind: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = f"py-lost-poll-{kind}-{uuid.uuid4().hex[:8]}"
    answered: list[dict[str, Any]] = []
    refusals = 7  # The client gives up after three requests, so this ends two of its calls.
    charged = 0
    send = httpx.AsyncHTTPTransport.handle_async_request

    async def unreliable(network: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        nonlocal refusals
        if request.url.path != f"/api/worker/{kind}-tasks/poll" or json.loads(request.content)["task_queue"] != queue:
            return await send(network, request)
        if len(answered) == 1 and refusals:
            refusals -= 1
            raise httpx.ConnectError("refused", request=request)
        response = await send(network, request)
        content = await response.aread()
        answer = json.loads(content)
        task = answer.get("body", answer).get("task")
        if task:
            answered.append(task)
            if len(answered) == 1:
                raise httpx.ReadError("lost", request=request)
        # aread() has unpacked the content.
        return httpx.Response(response.status_code, headers={"content-type": response.headers["content-type"]},
                              content=content)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", unreliable)

    @activity.defn(name="tests.lost-poll-answer.charge")
    async def charge() -> str:
        nonlocal charged
        charged += 1
        return "charged"

    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[Order], activities=[charge])
        running = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(
                workflow_type="tests.lost-poll-answer", workflow_id=queue, task_queue=queue)
            # A workflow task's lease is 10 seconds in these tests, and an activity's is longer.
            assert await handle.result(timeout=8) == "charged"
            if kind == "query":
                assert (await handle.query("state"))["result"] == "charged"
        finally:
            await worker.stop()
            await asyncio.gather(running, return_exceptions=True)

    assert refusals == 0
    identity = "query_task_id" if kind == "query" else "task_id"
    attempt = {"workflow": "workflow_task_attempt", "activity": "attempt_number", "query": "query_task_attempt"}[kind]
    assert (answered[0][identity], answered[0][attempt]) == (answered[1][identity], answered[1][attempt])
    assert charged == 1
