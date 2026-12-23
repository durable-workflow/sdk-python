from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections.abc import Generator
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

import durable_workflow.worker as worker_module
from durable_workflow import serializer, workflow
from durable_workflow.client import Client
from durable_workflow.errors import ServerError, Unauthorized
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.worker import Worker
from durable_workflow.workflow import WorkflowContext

POLL_KINDS = ["workflow", "activity", "query"]


@workflow.defn(name="tests.poll.failure.recovery")
class RecoveredWorkflow:
    def run(self, ctx: WorkflowContext, order: str) -> Generator[object, object, object]:
        charged = yield ctx.schedule_activity("charge", [order])
        return {"order": order, "charged": charged, "run": ctx.run_id}


async def test_recovered_poll_replays_recorded_activity_without_rescheduling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fixture = json.loads((Path(__file__).parent / "fixtures/replay_regressions/poll-error-recovery-cold-history.json")
                         .read_text())
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders", workflows=[RecoveredWorkflow])
    real_sleep = asyncio.sleep
    completed = asyncio.Event()
    calls = 0
    delays: list[float] = []
    task = {
        "task_id": "recovered-task", "workflow_task_attempt": 3,
        "workflow_type": fixture["workflow"]["type"], "workflow_id": "order-017",
        "run_id": fixture["workflow"]["run_id"], "payload_codec": "avro",
        "arguments": serializer.encode(fixture["workflow"]["input"]), "history_events": fixture["history"],
    }

    async def poll(**_: object) -> dict[str, object] | None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise Unauthorized()
        if calls == 2:
            raise ServerError(503, {})
        if calls == 3:
            raise httpx.ConnectError("runtime unavailable")
        if calls == 4:
            return task
        await completed.wait()
        worker._stop.set()
        return None

    async def complete(**_: object) -> dict[str, str]:
        completed.set()
        return {"outcome": "completed"}

    async def sleep(delay: float) -> None:
        delays.append(delay)

    client.poll_workflow_task.side_effect = poll
    client.complete_workflow_task.side_effect = complete
    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    await asyncio.wait_for(worker._poll_workflow_tasks(), timeout=2)
    await asyncio.gather(*worker._in_flight)
    await real_sleep(0)  # Let task done callbacks return their reservations.
    assert delays == [0.25, 0.5, 1]
    client.complete_workflow_task.assert_awaited_once()
    publication = client.complete_workflow_task.call_args.kwargs
    assert publication["task_id"] == "recovered-task"
    assert publication["workflow_task_attempt"] == 3
    commands = publication["commands"]
    assert len(commands) == 1
    assert commands[0]["type"] == "complete_workflow"
    assert serializer.decode_envelope(commands[0]["result"], codec="avro") == fixture["expected"]["result"]
    client.fail_workflow_task.assert_not_awaited()
    assert worker._workflow_reserved == 0


@pytest.mark.parametrize("kind", POLL_KINDS)
@pytest.mark.parametrize("successful_task", [False, True], ids=["empty", "task"])
@pytest.mark.parametrize("error", [
    Unauthorized("Invalid or missing authentication token"),
    ServerError(401, {"message": "private response"}),
    ServerError(403, {"message": "private response"}),
    ServerError(503, {}),
    httpx.ConnectError("connection refused"),
])
async def test_poll_failure_growth_cap_and_empty_success_reset(
    kind: str, successful_task: bool, error: Exception, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders")
    poll = getattr(client, f"poll_{kind}_task")
    calls = 0
    delays: list[float] = []

    async def respond(**_: object) -> dict[str, object] | None:
        nonlocal calls
        calls += 1
        if calls == 10:
            return {"task_id": "recovered"} if successful_task else None
        if calls == 12:
            worker._stop.set()
            return None
        raise error

    async def sleep(delay: float) -> None:
        if delay:
            delays.append(delay)

    dispatched: list[object] = []

    async def dispatch(task: object, **_: object) -> None:
        dispatched.append(task)
        if kind == "activity":
            worker._act_semaphore.release()

    poll.side_effect = respond
    monkeypatch.setattr(worker, f"_dispatch_{kind}_task", dispatch)
    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    await getattr(worker, f"_poll_{kind}_tasks")()
    await asyncio.gather(*worker._in_flight)

    # Full jitter capped at 10 s: uniform(0, min(10, 0.25 * 2**(n - 1))).
    assert delays == [0.25, 0.5, 1, 2, 4, 8, 10, 10, 10, 0.25]
    assert calls == 12
    assert len(dispatched) == int(successful_task)
    # Failed/empty polls must release their reservations before retrying.
    assert worker._act_semaphore._value == worker.max_concurrent_activity_tasks
    assert worker._workflow_reserved == 0


def test_jitter_uses_a_fresh_sample_with_bounded_delays(monkeypatch: pytest.MonkeyPatch) -> None:
    bounds: list[tuple[float, float]] = []

    def uniform(low: float, high: float) -> float:
        bounds.append((low, high))
        return low if len(bounds) % 2 else high

    monkeypatch.setattr(random, "uniform", uniform)
    backoff = worker_module._PollFailureBackoff()
    delays = [backoff.retry_delay(Unauthorized(), "workflow") for _ in range(8)]
    assert delays == [0, 0.5, 0, 2, 0, 8, 0, 10]
    assert bounds == [(0, 0.25), (0, 0.5), (0, 1), (0, 2), (0, 4), (0, 8), (0, 10), (0, 10)]


def test_a_bounded_server_retry_delay_is_still_honoured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    backoff = worker_module._PollFailureBackoff()
    assert backoff.retry_delay(ServerError(503, {}), "workflow", minimum_delay=7) == 7
    assert backoff.retry_delay(ServerError(503, {}), "workflow", minimum_delay=0.1) == 0.5


def test_a_long_outage_escalates_to_errors_and_resets_after_success(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    now = [1000.0]
    clock = SimpleNamespace(monotonic=lambda: now[0], perf_counter=time.perf_counter)
    monkeypatch.setattr(worker_module, "time", clock)
    backoff = worker_module._PollFailureBackoff()
    error = ServerError(503, {"reason": "storage_unavailable"})
    levels: list[tuple[float, int]] = []
    with caplog.at_level(logging.WARNING, logger="durable_workflow.worker"):
        for at in (0, 30, 59, 61, 120, 300, 362, 500, 663):
            now[0] = 1000.0 + at
            before = len(caplog.records)
            backoff.retry_delay(error, "activity")
            levels.extend((at, record.levelno) for record in caplog.records[before:])
        backoff.reset()  # a successful poll
        now[0] = 2000.0
        before = len(caplog.records)
        backoff.retry_delay(error, "activity")
        levels.extend(("after success", record.levelno) for record in caplog.records[before:])
    # Warning at the start; error once the outage reaches 60 s, then every 5 minutes.
    assert levels == [
        (0, logging.WARNING), (61, logging.ERROR), (362, logging.ERROR), (663, logging.ERROR),
        ("after success", logging.WARNING),
    ]
    assert "the Server hasn't answered the worker for 61 s" in caplog.text


@pytest.mark.parametrize("kind", POLL_KINDS)
async def test_changed_auth_failure_is_reported_immediately(
    kind: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders")
    getattr(client, f"poll_{kind}_task").side_effect = [
        Unauthorized(), Unauthorized(), ServerError(403, {}), ServerError(403, {}),
    ]
    delays: list[float] = []

    async def sleep(delay: float) -> None:
        delays.append(delay)
        if len(delays) == 4:
            worker._stop.set()

    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    with caplog.at_level(logging.WARNING, logger="durable_workflow.worker"):
        await getattr(worker, f"_poll_{kind}_tasks")()
    records = [r for r in caplog.records if r.name == "durable_workflow.worker"]
    # Every auth refusal is an error, not only a changed one.
    assert [r.levelno for r in records] == [logging.ERROR] * 4
    assert ["HTTP 401" in r.getMessage() for r in records] == [True, True, False, False]
    assert ["HTTP 403" in r.getMessage() for r in records] == [False, False, True, True]
    assert delays == [0.25, 0.5, 1, 2]  # A changed failure does not reset the request backoff.


@pytest.mark.parametrize("kind", POLL_KINDS)
@pytest.mark.parametrize("error,diagnostic", [
    (Unauthorized("private response"), "authentication failed (HTTP 401)"),
    (ServerError(403, {"message": "private response"}), "authorization failed (HTTP 403)"),
])
async def test_every_auth_refusal_is_an_error_and_polling_recovers_after_success(
    kind: str, error: Exception, diagnostic: str,
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders")
    now = 0.0
    calls = 0
    outcomes: list[str] = []

    async def respond(**_: object) -> None:
        nonlocal calls
        calls += 1
        if calls in (12, 14):
            if calls == 14:
                worker._stop.set()
            return None
        raise error

    async def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    getattr(client, f"poll_{kind}_task").side_effect = respond
    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    monkeypatch.setattr(worker_module, "time", SimpleNamespace(
        monotonic=lambda: now, perf_counter=time.perf_counter,
    ))
    monkeypatch.setattr(worker, "_record_poll_metrics", lambda _kind, outcome, _duration: outcomes.append(outcome))
    with caplog.at_level(logging.WARNING, logger="durable_workflow.worker"):
        await getattr(worker, f"_poll_{kind}_tasks")()

    records = [r for r in caplog.records if r.name == "durable_workflow.worker"]
    # Unlike other poll errors, auth refusals are never rate-limited: each of
    # the 12 is logged at ERROR, including the one after a later success. The
    # poller keeps retrying so rotated credentials recover without a restart.
    assert len(records) == 12
    assert all(r.levelno == logging.ERROR for r in records)
    assert all(diagnostic in r.getMessage() and "rotated credentials" in r.getMessage() for r in records)
    assert "private response" not in caplog.text
    assert outcomes.count("error") == 12
    assert outcomes.count("empty") == 2, "polling recovered after the refusals"


@pytest.mark.parametrize("kind", POLL_KINDS)
async def test_backoff_does_not_absorb_storage_admission(
    kind: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders")
    refusal = ServerError(503, {"reason": "storage_admission_unavailable"})
    getattr(client, f"poll_{kind}_task").side_effect = refusal
    sleep = AsyncMock()
    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    polling = getattr(worker, f"_poll_{kind}_tasks")()
    with pytest.raises(ServerError) as caught:
        await polling
    assert caught.value is refusal
    sleep.assert_not_awaited()


@pytest.mark.parametrize("kind", POLL_KINDS)
async def test_shutdown_interrupts_a_capped_backoff(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders", shutdown_timeout=0.5)
    getattr(client, f"poll_{kind}_task").side_effect = Unauthorized()
    waiting = asyncio.Event()
    real_sleep = asyncio.sleep

    async def sleep(delay: float) -> None:
        if delay == 10:
            waiting.set()
            await real_sleep(delay)

    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    task = asyncio.create_task(getattr(worker, f"_poll_{kind}_tasks")())
    worker._poller_tasks.add(task)
    try:
        await asyncio.wait_for(waiting.wait(), timeout=1)
        await asyncio.wait_for(worker.stop(), timeout=1)
        assert task.cancelled()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("kind", POLL_KINDS)
@pytest.mark.parametrize("status", [401, 403, 503, None], ids=["401", "403", "503", "transport"])
async def test_actual_client_poll_errors_back_off_then_recover(
    kind: str, status: int | None, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = Client(
        "https://runtime.example", worker_token="test-worker-token", namespace="orders",
        retry_policy=TransportRetryPolicy(max_attempts=1),
    )
    worker = Worker(client, task_queue="orders")
    calls = 0
    delays: list[float] = []

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert request.url.path == f"/api/worker/{kind}-tasks/poll"
        assert request.headers["Authorization"] == "Bearer test-worker-token"
        assert request.headers["X-Namespace"] == "orders"
        if calls in (4, 6):
            if calls == 6:
                worker._stop.set()
            return httpx.Response(200, json={"task": None})
        if status is None:
            raise httpx.ConnectError("runtime unavailable", request=request)
        return httpx.Response(status, json={"message": "poll refused"})

    async def sleep(delay: float) -> None:
        if delay:
            delays.append(delay)

    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(respond))
    client._runtime_external_payload_transport_resolved = True
    monkeypatch.setattr(worker_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    async with client:
        await getattr(worker, f"_poll_{kind}_tasks")()
    assert calls == 6
    assert delays == [0.25, 0.5, 1, 0.25]


async def test_a_lost_server_is_named_once_and_once_when_it_is_back(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    client = AsyncMock(spec=Client)
    worker = Worker(client, task_queue="orders")
    calls = dict.fromkeys(POLL_KINDS, 0)

    def respond(kind: str) -> object:
        async def poll(**_: object) -> None:
            calls[kind] += 1
            if calls[kind] < 5:
                raise httpx.ReadError("the connection broke in the middle of the answer")
            if min(calls.values()) > 5:
                worker._stop.set()

        return poll

    for kind in POLL_KINDS:
        getattr(client, f"poll_{kind}_task").side_effect = respond(kind)
    monkeypatch.setattr(random, "uniform", lambda low, high: 0.001)
    with caplog.at_level(logging.INFO, logger="durable_workflow.worker"):
        await asyncio.wait_for(asyncio.gather(*(getattr(worker, f"_poll_{kind}_tasks")() for kind in POLL_KINDS)), 5)
    lines = [record.getMessage() for record in caplog.records]
    assert [line.partition(":")[0] for line in lines if "lost the Server" in line] == ["the worker lost the Server"]
    # The transport's own message can hold a private address.
    assert "the worker lost the Server: ReadError; route=/worker/" in caplog.text
    assert "the connection broke in the middle of the answer" not in caplog.text
    assert sum("answers the worker again" in line for line in lines) == 1


async def test_a_worker_that_waits_for_its_server_to_start_says_so_once(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    worker = Worker(AsyncMock(spec=Client), task_queue="orders")
    answers = iter([httpx.ConnectError("refused")] * 4 + [None])

    async def register() -> None:
        if (error := next(answers)) is not None:
            raise error

    monkeypatch.setattr(worker, "_register", register)
    monkeypatch.setattr(random, "uniform", lambda low, high: 0.001)
    with caplog.at_level(logging.WARNING, logger="durable_workflow.worker"):
        await worker._register_through_transients()
    assert [record.getMessage().partition(":")[0] for record in caplog.records] == ["the worker can't register yet"]
