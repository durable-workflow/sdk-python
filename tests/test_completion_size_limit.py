"""Typed 413 for an oversized workflow-task completion (.github#228).

Server 3.6.0 refuses a workflow-task completion over its aggregate limit with
``413 payload_too_large`` and ``limit_kind: workflow_task_completion_bytes``.
So many steps in one task are a mistake in the workflow's code, which mustn't cost
the run: the worker fails the task with the size and the limit, and the run goes on
once the code is corrected (.github#1061).
"""
from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from durable_workflow import Client, Worker, WorkflowTaskCompletionTooLarge, serializer, workflow
from durable_workflow.errors import DurableWorkflowError, ServerError, _raise_for_status
from durable_workflow.retry_policy import TransportRetryPolicy
from durable_workflow.worker import _checkpoint_parts, _should_fail_workflow_task_after_completion_error

LIMIT = 4096
TYPED_413 = {
    "message": (
        f"Workflow task completion exceeds the maximum allowed size of {LIMIT} bytes. Each command's "
        "arguments may be up to 256 bytes; offload larger payloads or split the work across workflow tasks."
    ),
    "reason": "payload_too_large",
    "limit": LIMIT,
    "limit_kind": "workflow_task_completion_bytes",
    "protocol_version": "1.0",
    "server_capabilities": {},
}


@workflow.defn(name="completion-fan-out-wf")
class FanOutWorkflow:
    def run(self, ctx):  # type: ignore[no-untyped-def]
        yield [ctx.schedule_activity("act", ["x" * 2048]) for _ in range(4)]


def task() -> dict[str, Any]:
    return {
        "task_id": "task-413",
        "workflow_id": "wf-413",
        "run_id": "run-413",
        "workflow_type": "completion-fan-out-wf",
        "workflow_task_attempt": 3,
        "history_events": [],
        "arguments": serializer.encode([], codec="avro"),
        "payload_codec": "avro",
    }


def worker_for(responses: list[tuple[int, Any]], requests: list[httpx.Request]) -> tuple[Client, Worker]:
    """A real Client over a mocked HTTP transport; completions answer in order."""

    def reply(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/complete") or request.url.path.endswith("/fail"):
            requests.append(request)
            status, body = responses.pop(0) if responses else (200, {"outcome": "completed"})
            return httpx.Response(status, json=body)
        if request.url.path == "/api/cluster/info":
            return httpx.Response(200, json={"worker_protocol": {"server_capabilities": {}}})
        return httpx.Response(404, json={"reason": "not_found"})

    client = Client("https://runtime.example", worker_token="synthetic-worker", namespace="default",
                    retry_policy=TransportRetryPolicy(max_attempts=1))
    client._http = httpx.AsyncClient(base_url=client.base_url, transport=httpx.MockTransport(reply))
    worker = Worker(client, task_queue="q", workflows=[FanOutWorkflow], activities=[], worker_id="worker-413")
    return client, worker


def body(request: httpx.Request) -> dict[str, Any]:
    decoded = json.loads(request.content)
    assert isinstance(decoded, dict)
    return decoded


def test_typed_413_maps_to_typed_non_retryable_error_with_limit_and_size() -> None:
    with pytest.raises(WorkflowTaskCompletionTooLarge) as caught:
        _raise_for_status(413, TYPED_413, request_bytes=9000)
    error = caught.value
    assert isinstance(error, ServerError)
    assert (error.status, error.reason(), error.limit, error.size) == (413, "payload_too_large", LIMIT, 9000)
    assert error.limit_kind == "workflow_task_completion_bytes"
    assert error.non_retryable is True
    assert error.server_message == TYPED_413["message"]
    message = str(error)
    assert message.startswith("payload_too_large:")
    assert "9000 bytes" in message and f"{LIMIT} bytes" in message
    assert "child workflows" in message and "external payload storage" in message
    assert _should_fail_workflow_task_after_completion_error(error) is True


@pytest.mark.parametrize("payload", [
    {"reason": "payload_too_large", "limit": LIMIT},
    {"reason": "payload_too_large", "limit": LIMIT, "limit_kind": "something_else"},
    {"reason": "other", "limit_kind": "workflow_task_completion_bytes"},
    "Request Entity Too Large",
])
def test_other_413_bodies_stay_generic_server_errors(payload: Any) -> None:
    with pytest.raises(ServerError) as caught:
        _raise_for_status(413, payload, request_bytes=9000)
    assert type(caught.value) is ServerError


@pytest.mark.parametrize("status, refusal, says", [
    (413, "TYPED_413", ["{sent} bytes", f"limit of {LIMIT} bytes"]),
    (409, "TYPED_409", ["16777300 history bytes", "limit of 16777216 history bytes"]),
])
@pytest.mark.asyncio
async def test_too_much_in_one_task_fails_the_task_and_not_the_run(status: int, refusal: str, says: list[str]) -> None:
    requests: list[httpx.Request] = []
    client, worker = worker_for([(status, globals()[refusal])], requests)
    async with client:
        result = await worker._run_workflow_task(task())

    assert result is None
    assert [request.url.path for request in requests] == [
        "/api/worker/workflow-tasks/task-413/complete",
        "/api/worker/workflow-tasks/task-413/fail",
    ]
    refused, report = (body(request) for request in requests)
    assert [command["type"] for command in refused["commands"]] == [
        "record_version_marker", *["schedule_activity"] * 4,
    ]
    assert (report["lease_owner"], report["workflow_task_attempt"]) == ("worker-413", 3)
    assert report["failure"]["type"] == "WorkflowTaskCompletionRefused"
    for part in says:
        assert part.format(sent=len(requests[0].content)) in report["failure"]["message"]


@pytest.mark.parametrize("reason, warned", [("workflow_task_attempt_mismatch", False), ("invalid_request", True)])
@pytest.mark.asyncio
async def test_a_task_that_the_server_took_back_is_no_warning(
    reason: str, warned: bool, caplog: pytest.LogCaptureFixture,
) -> None:
    requests: list[httpx.Request] = []
    client, worker = worker_for([(409, TYPED_409), (409, {"reason": reason})], requests)
    async with client:
        await worker._run_workflow_task(task())

    assert [request.url.path.rsplit("/", 1)[-1] for request in requests] == ["complete", "fail"]
    assert ("failed to report workflow task" in caplog.text) is warned


@pytest.mark.asyncio
async def test_untyped_413_keeps_the_existing_task_failure() -> None:
    requests: list[httpx.Request] = []
    client, worker = worker_for([(413, {"reason": "payload_too_large", "limit": LIMIT})], requests)
    async with client:
        result = await worker._run_workflow_task(task())

    assert result is None
    assert [request.url.path for request in requests] == [
        "/api/worker/workflow-tasks/task-413/complete",
        "/api/worker/workflow-tasks/task-413/fail",
    ]
    failure = body(requests[1])["failure"]
    assert failure["type"] == "WorkflowTaskCompletionRefused"
    assert failure["reason"] == "workflow_task_completion_refused"
    assert failure["message"].startswith("The Server refused the workflow task's completion")


@pytest.mark.asyncio
async def test_5xx_completion_errors_still_retry_the_same_completion() -> None:
    requests: list[httpx.Request] = []
    client, worker = worker_for([(503, {"reason": "server_busy"}), (200, {"outcome": "completed"})], requests)
    async with client:
        with patch("durable_workflow.worker.asyncio.sleep", new_callable=AsyncMock):
            result = await worker._run_workflow_task(task())

    assert result is not None
    assert [request.url.path for request in requests] == ["/api/worker/workflow-tasks/task-413/complete"] * 2
    assert requests[0].content == requests[1].content


# A history-transaction budget refusal (409) is as deterministic as the
# typed 413: the same commands replay into the same refusal.
TYPED_409 = {
    "task_id": "task-413",
    "workflow_task_attempt": 3,
    "outcome": "completed",
    "recorded": False,
    "run_id": None,
    "run_status": None,
    "created_task_ids": [],
    "reason": "history_transaction_limit_exceeded",
    "limit_kind": "history_transaction_bytes",
    "current_value": 16_777_300,
    "configured_limit": 16_777_216,
    "message": "Structural limit exceeded: history_transaction_bytes: this workflow task completion would write "
    "16777300 history bytes in one transaction (limit 16777216).",
    "protocol_version": "1.20",
    "server_capabilities": {},
}


def test_typed_409_maps_to_a_history_limit_error_with_the_server_measure() -> None:
    from durable_workflow import WorkflowTaskHistoryLimitExceeded

    with pytest.raises(WorkflowTaskHistoryLimitExceeded) as caught:
        _raise_for_status(409, TYPED_409, context="task_completion", request_bytes=9000)
    error = caught.value
    assert isinstance(error, WorkflowTaskCompletionTooLarge) and isinstance(error, ServerError)
    assert (error.status, error.reason()) == (409, "history_transaction_limit_exceeded")
    assert error.limit_kind == "history_transaction_bytes"
    assert (error.limit, error.size) == (16_777_216, 16_777_300)
    assert error.non_retryable is True
    message = str(error)
    assert message.startswith("history_transaction_limit_exceeded:")
    assert "16777300 history bytes" in message and "limit of 16777216 history bytes" in message
    assert _should_fail_workflow_task_after_completion_error(error) is True


def test_an_untyped_409_budget_refusal_names_its_reason() -> None:
    from durable_workflow import WorkflowTaskHistoryLimitExceeded

    for reason in ("history_transaction_limit_exceeded", "completion_budget_exceeded"):
        with pytest.raises(WorkflowTaskHistoryLimitExceeded) as caught:
            _raise_for_status(409, {"reason": reason, "recorded": False}, context="task_completion")
        assert caught.value.limit_kind == reason
        assert (caught.value.limit, caught.value.size) == (None, None)
        assert str(caught.value).startswith(f"{reason}:")
        assert "external payload storage" not in str(caught.value)  # it doesn't make the events fewer


@pytest.mark.parametrize("status, payload, context", [
    (409, TYPED_409, ""),
    (409, {"reason": "invalid_commands"}, "task_completion"),
    (409, {**TYPED_409, "recorded": True}, "task_completion"),
    (422, TYPED_409, "task_completion"),
])
def test_other_responses_are_not_history_limit_errors(status: int, payload: Any, context: str) -> None:
    from durable_workflow import WorkflowTaskHistoryLimitExceeded

    with pytest.raises(DurableWorkflowError) as caught:
        _raise_for_status(status, payload, context=context)
    assert not isinstance(caught.value, WorkflowTaskHistoryLimitExceeded)


def test_a_checkpoint_is_split_only_behind_a_local_activity_that_ran() -> None:
    step = {"type": "record_side_effect", "result": "x" * 30}
    ran = {"type": "record_local_activity", "attempts": [{}], "result": "x" * 30}
    limit = len(json.dumps(ran)) // 4 + 1  # so a part has two of them at most

    assert _checkpoint_parts([ran] * 5, limit) == [[ran] * 2, [ran] * 2, [ran]]
    assert _checkpoint_parts([step] * 9 + [ran] * 2, limit) == [[step] * 9 + [ran], [ran]]
    assert _checkpoint_parts([ran] * 5, 1_000_000) == [[ran] * 5]
    assert list(map(len, _checkpoint_parts([ran] * 1_000, 1_000_000))) == [833, 167]  # three events each


@pytest.mark.parametrize("queue, field", [("a\ud83d", "queue"), ({"a\ud83d": 1}, "queue.a\\ud83d")])
@pytest.mark.asyncio
async def test_a_text_that_json_cannot_hold_fails_the_task_with_its_field(queue: Any, field: str) -> None:
    @workflow.defn(name="completion-fan-out-wf")
    class HalfAnEmoji:
        def run(self, ctx):  # type: ignore[no-untyped-def]
            yield ctx.schedule_activity("act", [], queue=queue)

    requests: list[httpx.Request] = []
    client, worker = worker_for([], requests)
    worker.workflows["completion-fan-out-wf"] = HalfAnEmoji
    async with client:
        assert await worker._run_workflow_task(task()) is None

    assert [request.url.path.rsplit("/", 1)[-1] for request in requests] == ["fail"]
    assert body(requests[0])["failure"]["message"] == (
        f"The worker can't send the workflow task's completion: The commands.0.{field} field must be valid Unicode."
    )
