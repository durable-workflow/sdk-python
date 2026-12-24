"""A stopping worker delivers the results of finished activities, or says that it couldn't (.github#933)."""
from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
import pytest

from durable_workflow import Client, Worker, activity
from durable_workflow.retry_policy import TransportRetryPolicy

from .fake_server import server_time
from .test_worker_transient_runtime import FlakyRuntime, activity_task

UNAVAILABLE = {"reason": "backend_unavailable"}
STORAGE_PRESSURE = {"reason": "storage_pressure", "storage_state": "draining", "retryable": True,
                    "retry_after_seconds": 1, "request_admitted": False}


@activity.defn(name="transient.echo")
async def echo(value: str) -> str:
    await asyncio.sleep(0.1)
    return value


@activity.defn(name="transient.echo")
async def endless(value: str) -> str:
    await asyncio.sleep(3600)
    return value


class StoppingRuntime(FlakyRuntime):
    """Hands out one activity and answers its completions from a list; the last answer repeats."""

    def __init__(self, *answers: Any) -> None:
        super().__init__("/never", failures=0)
        self.answers = list(answers)
        self.claimed = asyncio.Event()
        self.order: list[str] = []

    async def respond(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/activity-tasks/poll") and not self.claimed.is_set():
            self.claimed.set()
            return httpx.Response(200, json={"task": activity_task(), "server_time": server_time()})
        if path.endswith("/activity-tasks/task-1/complete"):
            self.order.append("complete")
            answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
            if answer == "away":
                raise httpx.ConnectError("connection refused", request=request)
            if answer == "silence":
                await asyncio.sleep(3600)
            return httpx.Response(answer[0], json=answer[1])
        if "/registrations/" in path:
            self.order.append("deregister")
            if self.answers == ["away"]:
                raise httpx.ConnectError("connection refused", request=request)
        return await super().respond(request)


async def stop_during(runtime: StoppingRuntime, handler: Any, shutdown_timeout: float) -> BaseException | None:
    client = Client("http://runtime.invalid", token="token", retry_policy=TransportRetryPolicy(max_attempts=1))
    client._http = httpx.AsyncClient(
        base_url="http://runtime.invalid", transport=httpx.MockTransport(runtime.respond))
    worker = Worker(client, task_queue="q", workflows=[], activities=[handler], worker_id="worker-1",
                    shutdown_timeout=shutdown_timeout)
    running = asyncio.create_task(worker.run())
    await asyncio.wait_for(runtime.claimed.wait(), 5)
    await asyncio.sleep(0.05)
    stopped, ran = await asyncio.wait_for(asyncio.gather(worker.stop(), running, return_exceptions=True), 20)
    await client.aclose()
    # run() decides the exit code of the process.
    assert (stopped is None) == (ran is None)
    return stopped


RECORDED = (200, {"task_id": "task-1", "activity_attempt_id": "attempt-1", "outcome": "completed", "recorded": True})


@pytest.fixture
def short(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("durable_workflow.worker._REPORT_GRACE_SECONDS", 1.0)
    monkeypatch.setattr("durable_workflow.worker._STOPPING_REQUEST_SECONDS", 0.2)
    monkeypatch.setattr("durable_workflow.worker._TRANSIENT_RETRY_BASE_SECONDS", 0.05)


@pytest.mark.usefixtures("short")
@pytest.mark.parametrize("shutdown_timeout", [5.0, 0.2])
@pytest.mark.parametrize("first", [
    (503, UNAVAILABLE), (503, STORAGE_PRESSURE), "silence",
])
async def test_the_report_is_repeated_until_the_server_takes_it(first: Any, shutdown_timeout: float) -> None:
    runtime = StoppingRuntime(first, RECORDED)
    assert await stop_during(runtime, echo, shutdown_timeout) is None
    assert runtime.order == ["complete", "complete", "deregister"]


@pytest.mark.usefixtures("short")
@pytest.mark.parametrize(("answer", "failure"), [
    ((503, UNAVAILABLE), "backend_unavailable"), ("silence", "did not answer"), ("away", "ConnectError"),
])
async def test_a_result_that_the_server_never_takes_ends_the_worker_with_its_name(
    answer: Any, failure: str, caplog: pytest.LogCaptureFixture,
) -> None:
    runtime = StoppingRuntime(answer)
    with caplog.at_level(logging.ERROR, "durable_workflow"):
        error = await stop_during(runtime, echo, 0.2)
    assert isinstance(error, RuntimeError)
    for text in ("activity transient.echo (workflow wf-1, attempt 1, task task-1)", failure,
                 "runs again if its retry policy allows it"):
        assert text in str(error)
        assert text in caplog.text
    assert runtime.order[-1] == "deregister"


@pytest.mark.usefixtures("short")
async def test_a_closed_attempt_is_an_answer() -> None:
    runtime = StoppingRuntime((409, {"reason": "stale_attempt", "activity_attempt_id": "attempt-1"}))
    assert await stop_during(runtime, echo, 0.2) is None


@pytest.mark.usefixtures("short")
async def test_an_activity_that_still_runs_is_named(caplog: pytest.LogCaptureFixture) -> None:
    runtime = StoppingRuntime(RECORDED)
    with caplog.at_level(logging.WARNING, "durable_workflow"):
        await stop_during(runtime, endless, 0.1)
    assert "activity transient.echo (workflow wf-1, attempt 1, task task-1) still runs" in caplog.text
