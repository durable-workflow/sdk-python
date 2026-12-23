"""A client that waits for a result outlasts an outage of the Server (durable-workflow/.github#928)."""
from __future__ import annotations

import asyncio
import logging
import traceback
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow import Client, _waiting
from durable_workflow.client import WorkflowExecution, WorkflowHandle
from durable_workflow.errors import RuntimeDiscoveryUnavailable, ServerError, Unauthorized, WorkflowNotFound
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.worker import Worker
from tests.test_poll_failure_backoff import RecoveredWorkflow
from tests.test_worker import mock_client  # noqa: F401  (shared fixture)

URL = "http://127.0.0.1:1"


def _run(status: str) -> WorkflowExecution:
    run = WorkflowExecution("order", "run", "flow", status, output="done")
    run._output_from_envelope = True
    return run


def _client(answers: list[Any]) -> Client:
    client = Client(URL)
    client._describe_workflow_execution = AsyncMock(side_effect=answers)  # type: ignore[method-assign]
    return client


@pytest.fixture(autouse=True)
def _short_delays(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_waiting, "_FIRST_OUTAGE_DELAY_SECONDS", 0.01)


@pytest.mark.asyncio
async def test_the_result_arrives_after_the_outage(caplog: pytest.LogCaptureFixture) -> None:
    client = _client([
        _run("running"), httpx.ConnectError("refused"), ServerError(503, {"reason": "storage_unavailable"}),
        ServerError(502, None), ServerError(504, None), ServerError(429, {"retry_after_seconds": 0}),
        httpx.ReadTimeout("late"), _run("completed"),
    ])
    with caplog.at_level(logging.WARNING, logger="durable_workflow.client"):
        assert await client.get_result(WorkflowHandle(client, "order", run_id="run", workflow_type="flow")) == "done"
    assert [record.getMessage() for record in caplog.records] == [
        f'workflow "order": the Server doesn\'t answer, the client keeps asking: '
        f"can't reach the Server at {URL} (refused); is it running there?",
    ]


@pytest.mark.asyncio
async def test_the_error_at_the_timeout_says_how_long_the_server_was_away() -> None:
    client = _client([])
    client._describe_workflow_execution.side_effect = httpx.ConnectError("refused")  # type: ignore[attr-defined]
    handle = WorkflowHandle(client, "order", run_id="run", workflow_type="flow")
    text = 'workflow "order": the Server hasn\'t answered for 1 s: can\'t reach'
    with pytest.raises(TimeoutError, match=text) as raised:
        await client.get_result(handle, timeout=0.6)
    assert isinstance(raised.value.__cause__, httpx.ConnectError)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    Unauthorized("no"), ServerError(403, None), WorkflowNotFound("order"), ServerError(500, None),
    httpx.UnsupportedProtocol("no scheme"),
])
async def test_an_answer_ends_the_wait(answer: Exception) -> None:
    client = _client([answer])
    with pytest.raises(type(answer)):
        await client.get_result(WorkflowHandle(client, "order", run_id="run", workflow_type="flow"))


@pytest.mark.asyncio
async def test_run_until_outlasts_the_outage(mock_client: AsyncMock) -> None:  # noqa: F811
    refused = httpx.ConnectError("refused")

    async def held(**_: Any) -> None:
        await asyncio.sleep(60)

    polls = [refused, refused]

    async def poll(**options: Any) -> None:
        if polls:
            raise polls.pop()
        await held(**options)

    mock_client.poll_workflow_task.side_effect = poll
    mock_client.describe_workflow.side_effect = [_run("running"), refused, refused, _run("running"), _run("completed")]
    worker = Worker(mock_client, task_queue="q1", workflows=[RecoveredWorkflow])
    assert (await worker.run_until(workflow_id="order", timeout=20)).status == "completed"


async def test_an_unreachable_server_shows_no_frames_of_the_http_client() -> None:
    async with Client("http://127.0.0.1:1", token="t", retry_policy=TransportRetryPolicy(max_attempts=1)) as client:
        with pytest.raises(RuntimeDiscoveryUnavailable, match="is it running there") as raised:
            await client.start_workflow(workflow_type="x", workflow_id="x", task_queue="x", input=[])
    assert isinstance(raised.value.__cause__, httpx.ConnectError)
    text = "".join(traceback.format_exception(raised.value))
    assert "httpx.ConnectError" in text
    assert "/httpx/" not in text and "/httpcore/" not in text
