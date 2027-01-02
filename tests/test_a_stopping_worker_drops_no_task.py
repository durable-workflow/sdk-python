"""What a stopping worker does with a task that the Server hands out at that moment (sdk-python#754).

The Server here is a real HTTP server on localhost. It leases a task to an open poll, and holds the
answer back while the worker stops. A worker that still runs something does the task or gives it back.
One that runs nothing signs off at once, and then the Server gives the task to another worker.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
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
        self.lease: dict[str, Any] = {}
        self.leased = asyncio.Event()
        self.open: set[str] = set()
        self.polls = 0
        self.admission = 0.0  #: Seconds that confirming an activity's start takes.
        self.settled: list[str] = []
        self.answers[ACTIVITY] = reserved()
        self.answers["/worker/activity-tasks/at-1/admit"] = admitted()
        self.answers["/worker/activity-tasks/at-1/release"] = RELEASED

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api")
        if path.endswith("/status"):
            return httpx.Response(200, json=observation(self.lease["task"]))
        if path.endswith("/deregister"):
            self.requests.append((request.method, path, None))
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
        self.polls += 1
        self.open.add(path)
        try:
            while not gone.is_set():
                if path in self.ready:
                    self.lease = self.ready.pop(path)
                    self.leased.set()
                    await asyncio.sleep(IN_TRANSIT)
                    return self.lease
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
                    if path.endswith("/admit"):
                        self.leased.set()
                        await asyncio.sleep(self.admission)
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
@pytest.mark.parametrize("ready", ["before the stop", "after the stop"])
async def test_a_busy_worker_does_what_its_open_polls_still_bring(kind: str, ready: str) -> None:
    path, task, settled = TASKS[kind]
    started, finish = asyncio.Event(), asyncio.Event()

    @activity.defn(name="greet")
    async def slow() -> str:
        started.set()
        await finish.wait()
        return "hello"

    async with working(workflows=[Order], activities=[slow]) as (native, worker):
        native.ready[ACTIVITY] = reserved()
        await started.wait()
        await native.all_polls()
        native.leased.clear()
        polls = native.polls
        if ready == "before the stop":
            native.ready[path] = task()
            await native.leased.wait()
        stopping = asyncio.ensure_future(worker.stop())
        await asyncio.sleep(0.1)
        if ready == "after the stop":
            await asyncio.sleep(2.5)  # The polls stay open as long as the activity runs.
            native.ready[path] = task()
        await asyncio.sleep(IN_TRANSIT + 0.3)
        assert native.settled == [settled]
        finish.set()
        await stopping
        assert native.settled == [settled, "/worker/activity-tasks/at-1/complete"]
        assert native.polls == polls, "a stopping worker started a new poll"


@pytest.mark.parametrize("kind", [None, *TASKS])
async def test_an_idle_worker_signs_off_at_once(kind: str | None) -> None:
    async with working(workflows=[Order], activities=[greet]) as (native, worker):
        if kind is not None:
            path, task, _ = TASKS[kind]
            native.ready[path] = task()
            await native.leased.wait()
        began = time.monotonic()
        await worker.stop()
        assert time.monotonic() - began < IN_TRANSIT
        assert native.settled == []


async def test_an_activity_whose_start_is_being_confirmed_runs() -> None:
    """The Server has counted the attempt, and nobody else would run it."""
    async with working(workflows=[Order], activities=[greet]) as (native, worker):
        native.admission = 0.3
        native.ready[ACTIVITY] = reserved()
        await native.leased.wait()
        native.leased.clear()
        await native.leased.wait()
        await worker.stop()
        assert native.settled == ["/worker/activity-tasks/at-1/complete"]


async def test_a_running_query_is_answered() -> None:
    running = threading.Event()

    @workflow.defn(name="slow-order")
    class SlowQuery(Order):
        @workflow.query("state")
        def state(self) -> str:
            running.set()
            time.sleep(0.3)
            return "open"

    async with working(workflows=[SlowQuery], activities=[greet]) as (native, worker):
        native.ready[QUERY] = {"task": query_delivery(
            lease_owner="worker", task_queue="queue", workflow_type="slow-order", query_name="state",
        )}
        await asyncio.to_thread(running.wait)
        await worker.stop()
        assert native.settled == ["/worker/query-tasks/query-1/complete"]


async def test_a_busy_worker_says_until_its_end_that_it_is_alive_and_takes_nothing() -> None:
    """Else the Server takes it for dead after 30 s, and gives its tasks to another worker."""
    started, finish = asyncio.Event(), asyncio.Event()

    @activity.defn(name="greet")
    async def slow() -> str:
        started.set()
        await finish.wait()
        return "hello"

    async with working(workflows=[Order], activities=[slow]) as (native, worker):
        native.ready[ACTIVITY] = reserved()
        await started.wait()
        worker._heartbeat_interval = 0.1
        before = len(native.requests)
        stopping = asyncio.ensure_future(worker.stop())
        await asyncio.sleep(0.8)
        finish.set()
        await stopping
        after = [(path, body) for _, path, body in native.requests[before:]]
        beats = [body for path, body in after if path.endswith("/worker/heartbeat")]
        assert len(beats) >= 3
        nothing = {"workflow_available": 0, "activity_available": 0, "session_available": 0}
        assert all(body["task_slots"] == nothing for body in beats)
        assert after[-1][0].endswith("/deregister")
