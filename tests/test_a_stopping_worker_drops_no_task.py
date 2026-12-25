"""What a stopping worker does with a task that the Server hands out at that moment (sdk-python#754).

The Server here is a real HTTP server on localhost. It leases a task to an open poll, and holds the
answer back until the worker stops. Like Native, it gives a repeated ``poll_request_id`` the same task.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest

from durable_workflow import Client, Worker, activity, serializer, workflow
from tests.fake_server import deregistration
from tests.test_activity_delivery import RELEASED, TOKEN, DeliveryServer, admitted, reserved
from tests.test_query_task_authority import delivery as query_delivery
from tests.test_query_task_authority import observation

IN_TRANSIT = 0.3  #: Seconds that the answer is on its way.
WORKFLOW, ACTIVITY, QUERY = (f"/worker/{kind}-tasks/poll" for kind in ("workflow", "activity", "query"))
NO_ARGUMENTS = serializer.envelope([], codec="avro")


@workflow.defn(name="order")
class Order:
    def run(self, ctx: workflow.WorkflowContext) -> str:
        return "done"

    @workflow.query("state")
    def state(self) -> str:
        return "open"

    @workflow.update("change")
    def change(self) -> None: ...

    @change.validator
    def check(self) -> None: ...


@activity.defn(name="greet")
async def greet() -> str:
    return "hello"


def order(**fields: Any) -> dict[str, Any]:
    return {"workflow_id": "order-1", "run_id": "run-1", "workflow_type": "order", "payload_codec": "avro", **fields}


TASKS: dict[str, tuple[str, Callable[[], dict[str, Any]], str]] = {
    "workflow": (WORKFLOW, lambda: {"task": order(
        task_kind="workflow", task_id="task-1", workflow_task_attempt=1, lease_owner="worker", arguments=NO_ARGUMENTS,
        history_events=[{"sequence": 1, "event_type": "WorkflowStarted", "payload": {}}],
    )}, "/worker/workflow-tasks/task-1/complete"),
    "update validation": (WORKFLOW, lambda: {"task": order(
        task_kind="update_validation", update_validation_task_id="check-1", update_validation_attempt=1,
        update_name="change", history_events=[], workflow_arguments=NO_ARGUMENTS, update_arguments=NO_ARGUMENTS,
    )}, "/worker/update-validation-tasks/check-1/approve"),
    "query": (QUERY, lambda: {"task": query_delivery(
        lease_owner="worker", task_queue="queue", workflow_type="order", query_name="state",
    )}, "/worker/query-tasks/query-1/complete"),
    "activity": (ACTIVITY, reserved, "/worker/activity-tasks/at-1/release"),
}


class Native(DeliveryServer):
    def __init__(self) -> None:
        super().__init__()
        self.ready: dict[str, dict[str, Any]] = {}
        self.leases: dict[tuple[str, str], dict[str, Any]] = {}
        self.leased = asyncio.Event()
        self.open: set[str] = set()
        self.settled: list[str] = []
        self.answers[ACTIVITY] = reserved()
        self.answers["/worker/activity-tasks/at-1/admit"] = admitted()
        self.answers["/worker/activity-tasks/at-1/release"] = RELEASED

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api")
        if path.endswith("/status"):
            return httpx.Response(200, json=observation(next(iter(self.leases.values()))["task"]))
        if path.endswith("/deregister"):
            return httpx.Response(200, json=deregistration("worker", TOKEN))
        if path.rsplit("/", 1)[1] in {"complete", "approve", "release", "fail", "reject"}:
            self.settled.append(path)
        return super().handle(request)

    async def all_polls(self) -> None:
        while len(self.open) < 3:
            await asyncio.sleep(0.01)

    async def poll(self, path: str, body: dict[str, Any], gone: asyncio.Event) -> dict[str, Any] | None:
        """The answer, or None once the worker has left the poll."""
        until = time.monotonic() + body["timeout_seconds"]
        key = (path, body["poll_request_id"])
        self.open.add(path)
        try:
            while not gone.is_set():
                if key in self.leases:
                    return self.leases[key]
                if path in self.ready:
                    self.leases[key] = self.ready.pop(path)
                    self.leased.set()
                    await asyncio.sleep(IN_TRANSIT)
                    return self.leases[key]
                if time.monotonic() >= until:
                    return {"task": None}
                await asyncio.sleep(0.01)
            return None
        finally:
            self.open.discard(path)

    async def connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            while True:
                head = (await reader.readuntil(b"\r\n\r\n")).decode()
                method, target, _ = head.split("\r\n")[0].split()
                headers = dict(line.lower().split(": ", 1) for line in head.split("\r\n")[1:] if line)
                content = await reader.readexactly(int(headers.get("content-length", 0)))
                request = httpx.Request(method, "http://native.invalid" + target, content=content)
                path = request.url.path.removeprefix("/api")
                if path.endswith("/poll"):
                    gone = asyncio.Event()
                    leaving = asyncio.ensure_future(reader.read(1))
                    leaving.add_done_callback(lambda _, gone=gone: gone.set())
                    answer = await self.poll(path, json.loads(content), gone)
                    if gone.is_set():
                        return
                    leaving.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await leaving
                    response = httpx.Response(200, json=answer)
                else:
                    response = self.handle(request)
                writer.write(f"HTTP/1.1 {response.status_code} OK\r\nContent-Type: application/json\r\n"
                             f"Content-Length: {len(response.content)}\r\n\r\n".encode() + response.content)
                await writer.drain()
        writer.close()


@asynccontextmanager
async def working(**options: Any) -> AsyncIterator[tuple[Native, Worker]]:
    native = Native()
    server = await asyncio.start_server(native.connection, "127.0.0.1", 0)
    async with Client(f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}", token="token") as client:
        worker = Worker(client, task_queue="queue", worker_id="worker", shutdown_timeout=5, **options)
        running = asyncio.ensure_future(worker.run())
        await native.all_polls()
        yield native, worker
        await worker.stop()
        await running
    server.close()


@pytest.mark.parametrize("kind", TASKS)
async def test_a_task_that_was_already_on_its_way_is_done_or_given_back(kind: str) -> None:
    path, task, settled = TASKS[kind]
    async with working(workflows=[Order], activities=[greet]) as (native, worker):
        native.ready[path] = task()
        await native.leased.wait()
        began = time.monotonic()
        await worker.stop()
        assert time.monotonic() - began < 2
    assert native.settled == [settled]


@pytest.mark.parametrize("kind", TASKS)
async def test_a_stopping_worker_asks_for_no_new_task(kind: str) -> None:
    """The other workers get what is ready from now on, also while this one still finishes an activity."""
    path, task, _ = TASKS[kind]
    started, finish = asyncio.Event(), asyncio.Event()

    @activity.defn(name="greet")
    async def slow() -> str:
        started.set()
        await finish.wait()
        return "hello"

    async with working(workflows=[Order], activities=[slow]) as (native, worker):
        native.ready[ACTIVITY] = reserved()
        await started.wait()
        native.leases.clear()
        await native.all_polls()
        stopping = asyncio.ensure_future(worker.stop())
        await asyncio.sleep(0.2)
        native.ready[path] = task()
        await asyncio.sleep(0.5)
        assert native.leases == {}
        finish.set()
        await stopping
    assert native.settled == ["/worker/activity-tasks/at-1/complete"]
