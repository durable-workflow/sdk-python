"""A heartbeat that gets no answer is sent again, and the activity goes on meanwhile."""
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Any

import httpx
import pytest

import durable_workflow
from durable_workflow import Client, Worker, _heartbeats, activity, serializer
from durable_workflow.activity import ActivityContext, ActivityInfo
from durable_workflow.errors import ActivityCancelled, ActivityFailure, ActivityWorkerLost, ServerError
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.workflow import RecordLocalActivity

from .fake_server import server_time
from .test_cooperative_remote_worker import make_owner, status, task
from .test_many_local_activities import Claim
from .test_worker_transient_5xx_retry import SERVER_ERROR, FailoverServer, failover_worker, lease

Answer = tuple[int, Any] | Exception | None
ACCEPTED: Answer = (200, {"can_continue": True, "cancel_requested": False})
OUTAGE = httpx.ConnectError("connection refused")


class HeartbeatServer:
    """Answers heartbeats from a script, where ``None`` is no answer at all, and then accepts them."""

    def __init__(self, *script: Answer) -> None:
        self.script = list(script)
        self.details: list[Any] = []

    async def respond(self, request: httpx.Request) -> httpx.Response:
        self.details.append(httpx.Response(200, content=request.content).json().get("details"))
        step = self.script.pop(0) if self.script else ACCEPTED
        if step is None:
            await asyncio.sleep(60)
        if isinstance(step, Exception):
            raise step
        assert step is not None
        return httpx.Response(step[0], json=step[1])

    async def received(self, number: int) -> None:
        async def enough() -> None:
            while len(self.details) < number:
                await asyncio.sleep(0.005)
        await asyncio.wait_for(enough(), timeout=5)


@pytest.fixture(autouse=True)
def short_pauses(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_heartbeats, "_PAUSE_SECONDS", 0.02)


def heartbeat_context(server: HeartbeatServer) -> ActivityContext:
    client = Client("http://runtime.invalid", token="token", retry_policy=TransportRetryPolicy(max_attempts=1))
    client._http = httpx.AsyncClient(base_url="http://runtime.invalid", transport=httpx.MockTransport(server.respond))
    return ActivityContext(client=client, info=ActivityInfo(
        task_id="t1", activity_type="export", activity_attempt_id="aa1", attempt_number=1,
        task_queue="q", worker_id="w1",
    ))


def test_there_is_no_error_for_an_outage() -> None:
    assert not hasattr(durable_workflow, "ActivityHeartbeatUnavailable")


@pytest.mark.parametrize("failure", [
    OUTAGE, httpx.ReadTimeout("read timed out"), httpx.RemoteProtocolError("the connection ended"),
    SERVER_ERROR[:2], (500, {"message": "Server Error"}), (502, "Bad Gateway"), (504, {}),
    (503, {"reason": "storage_unavailable"}), (503, {"reason": "backend_unavailable"}),
    (401, {"reason": "unauthorized"}),
], ids=lambda failure: type(failure).__name__ if isinstance(failure, Exception) else str(failure))
async def test_without_an_answer_it_is_sent_again_with_its_details(failure: Answer) -> None:
    server = HeartbeatServer(failure, failure)
    await heartbeat_context(server).heartbeat({"row": 3})
    assert server.details == [{"row": 3}] * 3


@pytest.mark.parametrize("sync", [False, True])
async def test_it_holds_the_activity_up_for_a_limited_time(monkeypatch: pytest.MonkeyPatch, sync: bool) -> None:
    monkeypatch.setattr(_heartbeats, "HOLD_SECONDS", 0.1)
    server = HeartbeatServer(None)
    ctx = heartbeat_context(server)
    started = time.monotonic()
    if sync:
        await asyncio.to_thread(ctx.heartbeat_sync, {"row": 1})
    else:
        await ctx.heartbeat({"row": 1})
    assert 0.1 <= time.monotonic() - started < 1
    ctx._stop_heartbeats()


def test_it_is_a_second() -> None:
    assert _heartbeats.HOLD_SECONDS == 1.0


@pytest.mark.parametrize(("left", "waits"), [(60, 10), (8, 4), (1.5, 1), (0.1, 1)])
def test_a_silent_request_leaves_time_for_another(left: float, waits: float) -> None:
    assert _heartbeats.patience(left, 10.0) == waits


def test_an_end_waits_for_a_slow_server() -> None:
    """It was given up after a second near the limit, sent again, and then it was too late."""
    assert _heartbeats.patience(1.5, 5.0, at_least=3.0) == 3.0


async def test_a_newer_one_takes_its_place(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_heartbeats, "HOLD_SECONDS", 0.01)
    server = HeartbeatServer(*[OUTAGE] * 1000)
    ctx = heartbeat_context(server)
    await ctx.heartbeat({"row": 1})
    await server.received(2)
    await ctx.heartbeat({"row": 2})
    await server.received(len(server.details) + 2)
    server.script.clear()
    sent = len(server.details)
    await server.received(sent + 1)
    await asyncio.sleep(0.1)
    assert server.details == sorted(server.details, key=lambda details: details["row"])
    assert server.details[sent:] == [{"row": 2}], "once the Server has answered, nothing is sent any more"


@pytest.mark.parametrize(("refusal", "raises"), [
    ((200, {"can_continue": False, "reason": "lease_expired", "cancel_requested": False}), ActivityWorkerLost),
    ((200, {"can_continue": True, "cancel_requested": True}), ActivityCancelled),
    ((409, {"reason": "stale_attempt", "recorded": False}), ServerError),
    ((500, {"reason": "invariant_violation"}), ServerError),
    ((503, {"reason": "server_error", "retryable": False}), ServerError),
    ((413, {"reason": "payload_too_large"}), ActivityFailure),
])
@pytest.mark.parametrize("late", [False, True])
async def test_a_refusal_counts_also_as_the_answer_to_a_repeated_one(
    monkeypatch: pytest.MonkeyPatch, refusal: Answer, raises: type[BaseException], late: bool,
) -> None:
    if not late:
        server = HeartbeatServer(refusal)
        ctx = heartbeat_context(server)
    else:
        monkeypatch.setattr(_heartbeats, "HOLD_SECONDS", 0.001)
        server = HeartbeatServer(OUTAGE, OUTAGE, refusal)
        ctx = heartbeat_context(server)
        await ctx.heartbeat({"row": 1})
        await server.received(3)
        await asyncio.sleep(0.05)
    sent = len(server.details)
    with pytest.raises(raises):
        await ctx.heartbeat({"row": 2})
    assert len(server.details) == (sent if late else 1), "the late refusal comes before anything is sent"
    assert ctx.is_cancelled is (raises is ActivityCancelled)


async def test_it_ends_with_the_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_heartbeats, "HOLD_SECONDS", 0.01)
    server = HeartbeatServer(*[OUTAGE] * 1000)
    ctx = heartbeat_context(server)
    await ctx.heartbeat()
    ctx._stop_heartbeats()
    await asyncio.sleep(0)
    sent = len(server.details)
    await asyncio.sleep(0.1)
    assert len(server.details) == sent


class FailoverHeartbeatServer(FailoverServer):
    """The failover fake Server with a scripted activity heartbeat route."""

    def __init__(self, heartbeats: list[tuple[int, Any, dict[str, str]]]) -> None:
        super().__init__({"heartbeat": heartbeats})
        self.heartbeats: list[dict[str, Any]] = []

    async def respond(self, request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/activity-tasks/task-1/heartbeat"):
            self.heartbeats.append(httpx.Response(200, content=request.content).json())
            failure = self.scripted("heartbeat")
            if failure is not None:
                return failure
            return httpx.Response(200, json={
                "task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "worker-1",
                "heartbeat_recorded": True, "can_continue": True, "cancel_requested": False, "reason": None,
                "last_heartbeat_at": server_time(), "lease_expires_at": server_time(400),
            })
        return await super().respond(request)

    @staticmethod
    def activity_task() -> dict[str, Any]:
        return {
            "task_id": "task-1", "activity_attempt_id": "attempt-1", "attempt_number": 1,
            "activity_execution_id": "execution-1", "activity_type": "heartbeat.failover.export",
            "workflow_id": "wf-1", "run_id": "run-1",
            "lease_owner": "worker-1", "task_queue": "q", "lease_expires_at": lease(300),
            "arguments": serializer.envelope([3], codec="avro"), "payload_codec": "avro",
        }


async def until(reached: Callable[[], Any]) -> None:
    for _ in range(500):
        if reached():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("it wasn't reached")


async def test_an_activity_completes_through_an_outage() -> None:
    status, body, _ = SERVER_ERROR
    server = FailoverHeartbeatServer([(status, body, {}), (503, {"reason": "storage_unavailable"}, {})])

    @activity.defn(name="heartbeat.failover.export")
    async def export(rows: int) -> int:
        for row in range(rows):
            await activity.context().heartbeat({"row": row})
        return rows

    client, worker, _ = failover_worker(server, workflows=[], activities=[export])
    running = asyncio.create_task(worker.run())
    try:
        await until(lambda: server.completions)
    finally:
        await worker.stop()
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        await client.aclose()
    assert [beat.get("details") for beat in server.heartbeats] == [{"row": row} for row in (0, 0, 0, 1, 2)]
    assert [completion["activity_attempt_id"] for completion in server.completions] == ["attempt-1"]
    assert serializer.decode_envelope(server.completions[0]["result"], codec="avro") == 3


async def test_a_local_activity_goes_on_while_the_server_is_silent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_heartbeats, "HOLD_SECONDS", 0.05)
    claim, steps = Claim(), []

    async def beats(number: int) -> int:
        claim.worker.client.heartbeat_workflow_task.side_effect = silent  # type: ignore[attr-defined]
        for step in range(3):
            await activity.context().heartbeat({"step": step})
            steps.append(step)
        return number

    async def silent(**_: Any) -> None:
        await asyncio.sleep(60)

    claim.worker.activities["tests.short"] = beats
    command = RecordLocalActivity("tests.short", [7])
    result = await asyncio.wait_for(
        claim.worker._execute_local_activity(claim.task, command, payload_codec="avro"), timeout=2)
    assert (result, steps) == (7, [0, 1, 2])
    assert command.outcome is not None
    assert [beat["details"] for beat in command.outcome["attempts"][0]["heartbeats"]] == [
        {"step": step} for step in range(3)]


def beats_in_a_process(marker: str) -> str:
    for step in range(2):
        activity.context().heartbeat_sync({"step": step})
    return marker


async def test_an_activity_in_a_process_goes_on_while_the_server_is_away() -> None:
    worker, client = await make_owner()
    sent: list[Any] = []

    async def heartbeat(**request: Any) -> dict[str, Any]:
        sent.append(request["details"])
        if len(sent) < 3:
            raise OUTAGE
        return status()

    client.heartbeat_activity_task.side_effect = heartbeat
    worker.activities["remote"] = beats_in_a_process
    try:
        assert await worker._run_activity_task(task("done")) == "completed"
    finally:
        await worker.stop()
    assert sent == [{"step": 0}, {"step": 0}, {"step": 0}, {"step": 1}]
    client.fail_activity_task.assert_not_awaited()


@pytest.mark.parametrize(("left", "waits"), [(60.0, 30.0), (200.0, 60.0), (None, 60.0)])
async def test_a_silent_completion_leaves_half_of_the_lease_for_another(left: float | None, waits: float) -> None:
    timeouts: list[float] = []

    async def respond(request: httpx.Request) -> httpx.Response:
        timeouts.append(request.extensions["timeout"]["read"])
        if len(timeouts) == 1:
            raise httpx.ReadTimeout("no answer")
        return httpx.Response(200, json={"outcome": "completed"})

    client = Client("http://runtime.invalid", token="t", retry_policy=TransportRetryPolicy(max_attempts=1), timeout=60)
    client._http = httpx.AsyncClient(base_url="http://runtime.invalid", transport=httpx.MockTransport(respond))
    worker = Worker(client, task_queue="q", workflows=[], activities=[])
    until = None if left is None else time.monotonic() + left
    await worker._send_while_leased("t1", "completion", lambda: until, lambda: client.complete_workflow_task(
        task_id="t1", lease_owner="w1", workflow_task_attempt=1, commands=[]))
    await client.heartbeat_worker(worker_id="w1")
    assert timeouts == pytest.approx([waits, waits, 60.0], abs=1)
