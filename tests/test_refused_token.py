"""A running worker rides out a refused token, and stops when one kind of request stays refused."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import threading
import time
from collections import Counter
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import activity, serializer, workflow
from durable_workflow._refused_token import RefusedToken
from durable_workflow.client import Client
from durable_workflow.errors import ServerError, Unauthorized, WorkerTokenRefused
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.worker import Worker
from tests.fake_server import deregistration
from tests.test_worker import compatible_cluster_info

TOKEN = "a-token-that-stays-private"


@workflow.defn(name="refused.token")
class Idle:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.start_timer(1)


@activity.defn(name="refused.token")
def idle() -> None: ...


class Runtime:
    def __init__(self) -> None:
        self.refuse: dict[str, int] = {}
        self.answers: Counter[tuple[str, int]] = Counter()
        runtime = self

        class Handler(BaseHTTPRequestHandler):
            def answer(self) -> None:
                path = self.path.removeprefix("/api")
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
                status = next((code for part, code in runtime.refuse.items() if part in path), 200)
                runtime.answers[path, status] += 1
                if status in (401, 403):
                    reply: Any = {"reason": "unauthorized", "message": "refused"}
                elif path == "/cluster/info":
                    reply = compatible_cluster_info(worker_protocol={
                        "version": "1.20", "server_capabilities": {"query_tasks": True},
                    })
                elif path == "/worker/register":
                    reply = {"registered": True, "worker_id": body["worker_id"], "registration_token": "a" * 32}
                elif path.endswith("/poll"):
                    time.sleep(0.02)
                    reply = {"task": None}
                elif "/worker/registrations/" in path:
                    reply = deregistration(path.split("/")[-2])
                else:
                    reply = {"acknowledged": True}
                sent = json.dumps(reply).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(sent)))
                self.end_headers()
                with contextlib.suppress(BrokenPipeError):  # a stopping worker leaves its polls
                    self.wfile.write(sent)

            do_GET = do_POST = do_DELETE = answer

            def log_message(self, *_: Any) -> None: ...

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def client(self) -> Client:
        return Client(self.url, token=TOKEN, retry_policy=TransportRetryPolicy(max_attempts=1))


@pytest.fixture
def runtime() -> Iterator[Runtime]:
    found = Runtime()
    yield found
    found.server.shutdown()


def make_worker(client: Client, timeout: float) -> Worker:
    return Worker(client, task_queue="orders", workflows=[Idle], activities=[idle], heartbeat_interval=0.05,
                  shutdown_timeout=2, refused_token_timeout=timeout)


async def until(condition: Any) -> None:
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.02)


@pytest.mark.parametrize("status", [401, 403])
@pytest.mark.parametrize("route", [
    "/worker/workflow-tasks/poll", "/worker/activity-tasks/poll", "/worker/query-tasks/poll", "/worker/heartbeat",
])
async def test_the_worker_stops_when_one_kind_of_request_stays_refused(
    runtime: Runtime, route: str, status: int, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger="durable_workflow.worker")
    async with runtime.client() as client:
        worker = make_worker(client, 0.5)
        running = asyncio.ensure_future(worker.run())
        await until(lambda: runtime.answers[route, 200])
        runtime.refuse[route] = status
        started = time.monotonic()
        with pytest.raises(WorkerTokenRefused) as stopped:
            await asyncio.wait_for(running, 20)
    assert time.monotonic() - started >= 0.5
    assert (stopped.value.route, stopped.value.status) == (route, status)
    assert runtime.answers[route, status] > 1
    assert f"{route} with HTTP {status}" in caplog.text
    assert TOKEN not in caplog.text + str(stopped.value)
    assert not client._worker_answer_observers


async def test_the_worker_goes_on_after_a_short_refusal(runtime: Runtime) -> None:
    async with runtime.client() as client:
        worker = make_worker(client, 5)
        running = asyncio.ensure_future(worker.run())
        await until(lambda: runtime.answers["/worker/workflow-tasks/poll", 200])
        runtime.refuse["/worker/"] = 401
        await until(lambda: runtime.answers["/worker/workflow-tasks/poll", 401] > 2)
        polled = runtime.answers["/worker/workflow-tasks/poll", 200]
        runtime.refuse.clear()
        await until(lambda: runtime.answers["/worker/workflow-tasks/poll", 200] > polled + 2)
        assert not running.done()
        await worker.stop()
        await running


async def test_a_worker_that_waits_to_poll_again_stops_at_once(runtime: Runtime) -> None:
    async with runtime.client() as client:
        worker = make_worker(client, 300)
        waiting = asyncio.Event()

        async def wait(_: float) -> None:
            waiting.set()
            await asyncio.sleep(60)

        worker._retry_sleep = wait
        running = asyncio.ensure_future(worker.run())
        await until(lambda: runtime.answers["/worker/activity-tasks/poll", 200])
        assert worker.client.activity_delivery_negotiated(worker.worker_id)
        runtime.refuse["/worker/activity-tasks/poll"] = 401
        await asyncio.wait_for(waiting.wait(), 5)
        began = time.monotonic()
        await worker.stop()
        await running
    assert time.monotonic() - began < 1.5


async def test_no_timeout_stops_at_the_first_refusal(runtime: Runtime) -> None:
    async with runtime.client() as client:
        running = asyncio.ensure_future(make_worker(client, 0).run())
        await until(lambda: runtime.answers["/worker/activity-tasks/poll", 200])
        runtime.refuse["/worker/activity-tasks/poll"] = 401
        with pytest.raises(WorkerTokenRefused):
            await asyncio.wait_for(running, 20)
    assert runtime.answers["/worker/activity-tasks/poll", 401] == 1


async def test_a_refusal_at_the_start_stops_at_once(runtime: Runtime) -> None:
    runtime.refuse["/worker/register"] = 401
    async with runtime.client() as client:
        with pytest.raises(Unauthorized):
            await asyncio.wait_for(make_worker(client, 300).run(), 10)
    assert runtime.answers["/worker/register", 401] == 1


@pytest.mark.parametrize("refusal", [Unauthorized("refused"), ServerError(403, {"reason": "forbidden"})])
async def test_finished_work_is_sent_again_while_the_lease_lasts(
    refusal: Exception, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders", workflows=[Idle], activities=[idle], worker_id="owner")
    monkeypatch.setattr(worker, "_sleep_before_retry", AsyncMock())
    client.complete_workflow_task.side_effect = [refusal, refusal, {}]
    await worker._complete_workflow_task_with_retry(task_id="task", attempt=1, commands=[])
    assert client.complete_workflow_task.await_count == 3
    client.complete_activity_task.side_effect = [refusal, {}]
    status = await worker._run_activity_task({
        "task_id": "activity", "activity_attempt_id": "attempt", "activity_type": "refused.token",
        "payload_codec": "avro", "arguments": serializer.envelope([], codec="avro"),
    })
    assert status == "completed"
    assert client.complete_activity_task.await_count == 2


def test_each_kind_is_counted_from_its_first_refusal() -> None:
    now = 0.0
    refused = RefusedToken(300, clock=lambda: now)
    assert refused.answered("/worker/heartbeat", 401) is None
    now = 200.0
    assert refused.answered("/worker/workflow-tasks/poll", 403) is None
    # Neither another kind's success nor an unwell Server says anything about this one.
    assert refused.answered("/worker/activity-tasks/poll", 200) is None
    assert refused.answered("/worker/heartbeat", 503) is None
    now = 300.0
    stopped = refused.answered("/worker/heartbeat", 403)
    assert stopped is not None
    assert (stopped.route, stopped.status, stopped.seconds) == ("/worker/heartbeat", 403, 300.0)
    # A conflict comes from a Server that has accepted the token.
    assert refused.answered("/worker/workflow-tasks/poll", 409) is None
    now = 599.0
    assert refused.answered("/worker/workflow-tasks/poll", 401) is None
    now = 899.0
    assert refused.answered("/worker/workflow-tasks/poll", 401) is not None


@pytest.mark.parametrize("value", [-1, float("inf"), float("nan"), True, "300"])
def test_the_timeout_must_be_a_number_of_seconds(value: Any) -> None:
    with pytest.raises(ValueError, match="refused_token_timeout"):
        Worker(Client("http://localhost"), task_queue="orders", refused_token_timeout=value)
