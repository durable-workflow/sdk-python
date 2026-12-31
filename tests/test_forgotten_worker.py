"""A running worker registers again when the Server no longer knows it."""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
import time
from collections import Counter
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from durable_workflow import activity, serializer, workflow
from durable_workflow.client import Client
from durable_workflow.errors import DurableWorkflowError, ServerError
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.worker import Worker
from tests.fake_server import activity_claim, deregistration, lease_renewal, server_time
from tests.test_worker import compatible_cluster_info


@workflow.defn(name="forgotten.worker")
class Idle:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.start_timer(1)


@activity.defn(name="forgotten.worker")
def idle() -> None: ...


class Runtime:
    def __init__(self) -> None:
        self.known: set[str] = set()
        self.registrations = 0
        self.refuse_registration = False
        # Another worker got a task of this one. Its polls come back empty until it registers again.
        self.superseded = False
        # Another process has registered the worker ID.
        self.taken = False
        self.activity: dict[str, Any] | None = None
        self.claimed = False
        self.calls: list[str] = []
        self.answers: Counter[tuple[str, int]] = Counter()
        # Offers a workflow task, and forgets the worker at its request that ends so.
        self.forget_at = ""
        self.offered = False
        self.task_requests: list[str] = []
        runtime = self

        class Handler(BaseHTTPRequestHandler):
            def answer(self) -> None:
                path = self.path.removeprefix("/api")
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
                status = 200
                if path == "/worker/register":
                    if runtime.refuse_registration:
                        status = 403
                    else:
                        runtime.known.add(body["worker_id"])
                        runtime.superseded = False
                        runtime.calls.append("register")
                        runtime.registrations += 1
                elif "/workflow-tasks/task-1/" in path:
                    runtime.task_requests.append(path.rsplit("/", 1)[1])
                    if runtime.task_requests[-1] == runtime.forget_at:
                        runtime.known.clear()
                    if not runtime.known:
                        status = 409
                elif path == "/worker/heartbeat" and (runtime.taken or runtime.superseded):
                    status = 409
                elif path == "/worker/heartbeat" and body["worker_id"] not in runtime.known:
                    status = 404
                elif path.endswith("/poll") and body["worker_id"] not in runtime.known:
                    status = 409
                runtime.answers[path, status] += 1
                if status != 200:
                    reason = "worker_not_registered" if status != 403 else "invalid_registration"
                    if runtime.taken:
                        reason = "lease_credential_mismatch"
                    elif runtime.superseded:
                        reason = "worker_registration_superseded"
                    reply: Any = {"reason": reason, "server_capabilities": {"a_long_list": True}}
                    if path == "/worker/query-tasks/poll" and runtime.superseded:
                        status, reply = 200, {"task": None, "poll_status": "stale_worker_registration"}
                elif path == "/cluster/info":
                    reply = compatible_cluster_info(worker_protocol={
                        "version": "1.20", "server_capabilities": {"query_tasks": True},
                    })
                elif path == "/worker/register":
                    reply = {"registered": True, "worker_id": body["worker_id"], "registration_token": "a" * 32}
                elif path == "/worker/workflow-tasks/poll" and runtime.forget_at and not runtime.offered:
                    runtime.offered = True
                    reply = {"task": {
                        "task_id": "task-1", "workflow_id": "order-1", "run_id": "run-1",
                        "workflow_type": "unknown" if runtime.forget_at == "fail" else "order",
                        "workflow_task_attempt": 1, "payload_codec": "avro", "lease_owner": body["worker_id"],
                        "next_history_page_token": "more" if runtime.forget_at == "history" else None,
                        "history_events": [{"sequence": 1, "event_type": "WorkflowStarted", "payload": {}}],
                    }}
                elif path == "/worker/activity-tasks/poll" and runtime.activity and not runtime.claimed:
                    runtime.claimed = True
                    reply = {"task": runtime.activity, "server_time": server_time()}
                elif path.endswith("/renew-lease") and runtime.activity:
                    reply = lease_renewal(runtime.activity, server_time=server_time())
                elif path.endswith("/activity-tasks/task-2/complete"):
                    runtime.calls.append("complete")
                    reply = {"outcome": "completed", "recorded": True}
                elif path.endswith("/poll"):
                    time.sleep(0.02)
                    reply = {"task": None}
                elif "/worker/registrations/" in path:
                    runtime.calls.append("deregister")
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
        return Client(self.url, retry_policy=TransportRetryPolicy(max_attempts=1))


@pytest.fixture
def runtime() -> Iterator[Runtime]:
    found = Runtime()
    yield found
    found.server.shutdown()


def make_worker(client: Client, **options: Any) -> Worker:
    return Worker(client, task_queue="orders", workflows=[Idle], activities=[idle], shutdown_timeout=2, **options)


async def until(condition: Any) -> None:
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.02)


async def test_a_forgotten_worker_registers_again(runtime: Runtime, caplog: pytest.LogCaptureFixture) -> None:
    async with runtime.client() as client:
        worker = make_worker(client)
        running = asyncio.ensure_future(worker.run())
        await until(lambda: runtime.answers["/worker/activity-tasks/poll", 200])
        runtime.known.clear()
        await until(lambda: runtime.registrations == 2)
        kinds = [f"/worker/{kind}-tasks/poll" for kind in ("workflow", "activity", "query")]
        polled = {kind: runtime.answers[kind, 200] for kind in kinds}
        await until(lambda: all(runtime.answers[kind, 200] > polled[kind] + 2 for kind in kinds))
        assert not running.done()
        await worker.stop()
        await running
    assert runtime.registrations == 2
    assert caplog.text.count("registers again") == 1
    assert "a_long_list" not in caplog.text
    assert "query poll" not in caplog.text


@pytest.mark.parametrize("roles", [{"workflows": [Idle]}, {"activities": [idle]}])
async def test_a_heartbeat_finds_it_too(runtime: Runtime, roles: dict[str, Any]) -> None:
    async with runtime.client() as client:
        worker = Worker(client, task_queue="orders", heartbeat_interval=0.05, shutdown_timeout=2, **roles)
        await worker._register()
        runtime.known.clear()
        assert await worker._send_heartbeat() is None
        assert runtime.registrations == 2
        assert await worker._send_heartbeat() == {"acknowledged": True}


@pytest.mark.parametrize("busy", [False, True])
async def test_a_superseded_worker_finishes_its_activities_and_registers_again(
    runtime: Runtime, caplog: pytest.LogCaptureFixture, busy: bool,
) -> None:
    began, finish = asyncio.Event(), asyncio.Event()

    @activity.defn(name="slow")
    async def slow() -> str:
        began.set()
        await finish.wait()
        return "done"

    if busy:
        runtime.activity = activity_claim(
            task_id="task-2", activity_type="slow", task_queue="orders", lease_owner="w",
            arguments=serializer.envelope([], codec="avro"),
        )
    async with runtime.client() as client:
        worker = Worker(client, task_queue="orders", worker_id="w", workflows=[Idle], activities=[slow],
                        heartbeat_interval=0.05, shutdown_timeout=2)
        running = asyncio.ensure_future(worker.run())
        await until(lambda: runtime.answers["/worker/activity-tasks/poll", 200])
        if busy:
            await asyncio.wait_for(began.wait(), 5)
        runtime.superseded = True
        if busy:
            await until(lambda: "finishes what it runs (1) and registers again" in caplog.text)
            await asyncio.sleep(0.3)
            polled = runtime.answers.copy()
            await asyncio.sleep(0.3)
            assert runtime.calls == ["register"]
            assert all(runtime.answers[f"/worker/{kind}-tasks/poll", 200] == polled[f"/worker/{kind}-tasks/poll", 200]
                       for kind in ("workflow", "activity"))
            finish.set()
        await until(lambda: runtime.registrations == 2)
        polled = runtime.answers.copy()
        await until(lambda: all(runtime.answers[f"/worker/{kind}-tasks/poll", 200]
                                > polled[f"/worker/{kind}-tasks/poll", 200] + 2 for kind in ("workflow", "activity")))
        await worker.stop()
        await running
    assert runtime.calls == ["register", *(["complete"] if busy else []), "register", "deregister"]
    assert caplog.text.count("registers again") == 1


async def test_a_worker_whose_id_another_process_registered_stops(
    runtime: Runtime, caplog: pytest.LogCaptureFixture,
) -> None:
    async with runtime.client() as client:
        worker = Worker(client, task_queue="orders", worker_id="fixed", workflows=[Idle], activities=[idle],
                        heartbeat_interval=0.05, shutdown_timeout=2)
        running = asyncio.ensure_future(worker.run())
        await until(lambda: runtime.answers["/worker/activity-tasks/poll", 200])
        runtime.taken = True
        with pytest.raises(DurableWorkflowError, match="another process has registered the worker ID 'fixed'"):
            await asyncio.wait_for(running, 5)
        # The server may count a poll that was under way only now. A worker that goes on asks every 20 ms.
        await asyncio.sleep(0.3)
        polled = runtime.answers.copy()
        await asyncio.sleep(0.3)
        assert runtime.answers == polled
    assert runtime.calls == ["register"]
    assert caplog.text.count("another process has registered") == 1


async def test_a_refused_report_asks_at_once_whose_id_it_is(runtime: Runtime) -> None:
    @workflow.defn(name="order")
    class Order:
        def run(self, ctx: workflow.WorkflowContext) -> str:
            return "done"

    runtime.forget_at = "complete"
    runtime.taken = True
    async with runtime.client() as client:
        worker = Worker(client, task_queue="orders", worker_id="fixed", workflows=[Order], heartbeat_interval=600,
                        shutdown_timeout=2)
        with pytest.raises(DurableWorkflowError, match="another process has registered the worker ID 'fixed'"):
            await asyncio.wait_for(worker.run(), 5)
    assert runtime.answers["/worker/heartbeat", 409] == 1


async def test_an_older_token_of_the_same_worker_is_no_other_process(runtime: Runtime) -> None:
    async with runtime.client() as client:
        worker = make_worker(client)
        mismatch = ServerError(409, {"reason": "lease_credential_mismatch"})
        worker._registered_again_at = time.perf_counter()
        await worker._stop_if_worker_id_is_taken(mismatch, worker._registered_again_at - 1)
        with pytest.raises(DurableWorkflowError):
            await worker._stop_if_worker_id_is_taken(mismatch, time.perf_counter())


@pytest.mark.parametrize("reason", ["worker_not_registered", "stale_worker_registration"])
async def test_a_query_poll_leaves_the_registration_to_the_other_polls(
    runtime: Runtime, caplog: pytest.LogCaptureFixture, reason: str,
) -> None:
    runtime.superseded = reason == "stale_worker_registration"
    async with runtime.client() as client:
        with pytest.raises(ServerError, match=reason):
            await client.poll_query_task(worker_id="nobody", task_queue="orders", timeout=1)
        runtime.answers.clear()
        worker = make_worker(client)
        polling = asyncio.ensure_future(worker._poll_query_tasks())
        await asyncio.sleep(0.5)
        polling.cancel()
        await asyncio.gather(polling, return_exceptions=True)
    assert runtime.answers["/worker/query-tasks/poll", 409] == 1
    assert runtime.registrations == 0


@pytest.mark.parametrize("at", ["complete", "fail", "history"])
async def test_a_worker_forgotten_during_a_workflow_task_drops_the_task(
    runtime: Runtime, caplog: pytest.LogCaptureFixture, at: str,
) -> None:
    @workflow.defn(name="order")
    class Order:
        def run(self, ctx: workflow.WorkflowContext) -> str:
            return "done"

    runtime.forget_at = at
    async with runtime.client() as client:
        worker = Worker(client, task_queue="orders", workflows=[Order], shutdown_timeout=2)
        running = asyncio.ensure_future(worker.run())
        await until(lambda: runtime.registrations == 2)
        polled = runtime.answers["/worker/workflow-tasks/poll", 200]
        await until(lambda: runtime.answers["/worker/workflow-tasks/poll", 200] > polled + 2)
        assert not running.done()
        await worker.stop()
        await running
    assert runtime.registrations == 2
    assert runtime.task_requests == [at]
    assert caplog.text.count("registers again") == 1
    if at != "fail":  # That task had a fault of its own, and its report was refused.
        assert "worker_not_registered" not in caplog.text


async def test_it_waits_longer_each_time(runtime: Runtime, monkeypatch: pytest.MonkeyPatch,
                                         caplog: pytest.LogCaptureFixture) -> None:
    waits: list[float] = []

    async def wait_for(waited: Any, timeout: float) -> None:
        waited.close()
        waits.append(timeout)
        raise asyncio.TimeoutError

    async with runtime.client() as client:
        worker = make_worker(client)
        await worker._register()
        forgotten = ServerError(409, {"reason": "worker_not_registered"})
        monkeypatch.setattr("durable_workflow.worker.asyncio.wait_for", wait_for)
        for _ in range(9):
            assert await worker._registered_again(forgotten, time.perf_counter())
        # A refusal of a request from before the registration changes nothing.
        assert await worker._registered_again(forgotten, 0.0)
    assert waits == [1, 2, 4, 8, 16, 32, 60, 60]
    assert runtime.registrations == 10
    assert caplog.text.count("registers again") == 9


async def test_only_an_unknown_registration_counts(runtime: Runtime) -> None:
    async with runtime.client() as client:
        worker = make_worker(client)
        for reason in ("stale_worker_registration", "unsupported_protocol_version"):
            assert not await worker._registered_again(ServerError(409, {"reason": reason}), time.perf_counter())
    assert runtime.registrations == 0


async def test_the_cached_runs_are_thrown_away(runtime: Runtime) -> None:
    async with runtime.client() as client:
        worker = make_worker(client, sticky_cache_capacity=10)
        await worker._register()
        worker._sticky_cache._entries["run"] = object()
        forgotten = ServerError(409, {"reason": "worker_not_registered"})
        assert await worker._registered_again(forgotten, time.perf_counter())
        assert not worker._sticky_cache._entries


async def test_a_refused_registration_ends_the_worker(runtime: Runtime, caplog: pytest.LogCaptureFixture) -> None:
    async with runtime.client() as client:
        running = asyncio.ensure_future(make_worker(client).run())
        await until(lambda: runtime.answers["/worker/activity-tasks/poll", 200])
        runtime.refuse_registration = True
        runtime.known.clear()
        with pytest.raises(ServerError):
            await asyncio.wait_for(running, 20)
    assert caplog.text.count("the Server refused to register it again") == 1


def test_an_error_text_leaves_the_capability_list_out() -> None:
    error = ServerError(404, {"reason": "task_not_found", "server_capabilities": {"a_long_list": True}})
    assert str(error) == "server returned 404: {'reason': 'task_not_found'}"
    assert error.body == {"reason": "task_not_found", "server_capabilities": {"a_long_list": True}}
