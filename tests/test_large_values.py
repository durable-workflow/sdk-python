"""Values the Server doesn't take by default (durable-workflow/.github#1060)."""

from __future__ import annotations

import json
from collections.abc import Generator
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import durable_workflow.worker as worker_module
from durable_workflow import Client, Worker, WorkflowStreamAppendItem, activity, serializer, workflow
from durable_workflow.errors import ActivityFailed
from tests.applied_messages import applied
from tests.test_runtime_external_payload_transport import FakeRuntimePayloadServer

INFO = FakeRuntimePayloadServer(threshold_bytes=2 * 1024 * 1024, max_payload_bytes=64 * 1024 * 1024).cluster_info()
INFO["limits"] = {"max_payload_bytes": 2 * 1024 * 1024, "max_workflow_task_completion_bytes": 32 * 1024 * 1024}
INFO["namespace"]["external_payload_storage"].update(configured=False, enabled=False, status="unconfigured")
ran: list[int] = []


@activity.defn(name="large.text")
async def text(size: int, fails: bool = False) -> str:
    ran.append(size)
    if fails:
        raise ValueError("it broke")
    return "x" * size


@activity.defn(name="large.length")
async def length(taken: str) -> int:
    ran.append(len(taken))
    return len(taken)


@workflow.defn(name="large.values")
class LargeValues:
    @workflow.update("answer")
    def answer(self, size: int) -> str:
        return "x" * size

    def run(
        self, ctx: Any, sizes: list[int], last: Any = None, takes: int = 0, step: str = "",
    ) -> Generator[Any, Any, Any]:
        types = []
        if step == "side_effect":
            yield ctx.side_effect(lambda: "x" * 3_000_000)
        elif step == "stream":
            yield ctx.append_workflow_stream("output", [WorkflowStreamAppendItem(payload="x" * 3_000_000)])
        for _ in range(20 if takes else 0):
            yield ctx.local_activity("large.length", ["x" * takes])
        for size in sizes:
            try:
                yield ctx.local_activity("large.text", [abs(size), size < 0], retry_policy={"max_attempts": 1})
                types.append("done")
            except ActivityFailed as error:
                types.append(error.exception_type)
        if last is not None:
            yield ctx.schedule_activity("large.text", ["x" * last])
        return types


async def run(arguments: list[Any], history: list[dict[str, Any]] | None = None) -> tuple[str, dict[str, Any]]:
    """Runs one workflow task, and returns the last request of the worker about it."""
    ran.clear()
    sent: list[tuple[str, dict[str, Any]]] = []

    def serve(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/cluster/info":
            return httpx.Response(200, json=INFO)
        sent.append((request.url.path.rsplit("/", 1)[1], json.loads(request.content)))
        return httpx.Response(200, json={"recorded": True, "outcome": "completed"})

    async with Client("http://test", worker_token="worker", namespace="billing") as client:
        client._cluster_info = INFO
        client._http._transport = httpx.MockTransport(serve)
        worker = Worker(client, task_queue="queue", workflows=[LargeValues], activities=[text, length])
        worker._renew_local_workflow_lease = AsyncMock(return_value=False)  # type: ignore[method-assign]
        await worker._run_workflow_task({
            "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "workflow", "run_id": "run",
            "workflow_type": "large.values", "history_events": history or [],
            "arguments": serializer.envelope(arguments), "payload_codec": "avro",
        })
    return sent[-1]


async def test_a_local_activity_with_too_large_a_result_fails_once() -> None:
    path, body = await run([[3_000_000]])
    record, end = body["commands"]
    assert (path, ran) == ("complete", [3_000_000])
    assert (record["exception_type"], record["non_retryable"]) == ("ActivityResultTooLarge", True)
    assert "4000020 bytes is over the Server's limit of 2097152; external payload storage" in record["message"]
    assert serializer.decode_envelope(end["result"]) == ["ActivityResultTooLarge"]


async def test_a_large_result_and_a_failure_fit_in_one_report() -> None:
    path, body = await run([[1_500_000, -1]])
    assert (path, ran) == ("complete", [1_500_000, 1])
    assert [command["type"] for command in body["commands"]] == [
        "record_local_activity", "record_local_activity", "complete_workflow",
    ]


async def test_large_results_are_recorded_before_the_next_local_activity() -> None:
    path, body = await run([[1_500_000] * 20])
    assert (path, ran) == ("complete", [1_500_000] * 2)
    assert [command["type"] for command in body["commands"]] == ["record_local_activity"] * 2


@pytest.mark.parametrize(("size", "kind"), [(196_580, "complete_update"), (196_610, "fail_update")])
async def test_an_answer_above_the_servers_limit_fails_the_update(size: int, kind: str) -> None:
    accepted = {"update_id": "update", "update_name": "answer", "arguments": serializer.encode([size]),
                "payload_codec": "avro"}
    path, body = await run([[10]], applied([{"event_type": "UpdateAccepted", "payload": accepted}]))
    answer = next(command for command in body["commands"] if command["type"].endswith("_update"))
    assert (path, ran, answer["type"]) == ("complete", [10], kind)
    if kind == "fail_update":
        assert answer["exception_type"] == "UpdateResultTooLarge"
        assert "bytes is over the Server's limit of 262144" in answer["message"]


@pytest.mark.parametrize("step", ["side_effect", "stream"])
async def test_a_too_large_step_fails_the_task_before_a_local_activity_runs(step: str) -> None:
    path, body = await run([[10], None, 0, step])
    assert (path, body["failure"]["reason"], ran) == ("fail", "payload_encode_failed", [])


async def test_a_local_activity_with_too_large_an_argument_never_runs() -> None:
    path, body = await run([[], None, 3_000_000])
    assert (path, body["failure"]["reason"], ran) == ("fail", "payload_encode_failed", [])


async def test_large_arguments_are_recorded_before_the_next_local_activity() -> None:
    path, body = await run([[], None, 1_000_000])
    assert (path, len(ran)) == ("complete", 2)
    assert [command["type"] for command in body["commands"]] == ["record_local_activity"] * 2


async def test_each_local_activity_is_measured_once(monkeypatch: pytest.MonkeyPatch) -> None:
    measured: list[Any] = []
    size = worker_module._local_activity_bytes
    monkeypatch.setattr(worker_module, "_local_activity_bytes", lambda ran: measured.append(ran) or size(ran))
    path, _ = await run([[1] * 30])
    assert (path, len(ran), len(measured)) == ("complete", 30, 29)


async def test_any_other_value_fails_the_task() -> None:
    path, body = await run([[], 3_000_000])
    assert (path, body["failure"]["reason"]) == ("fail", "payload_encode_failed")
    assert "over the Server's limit of 2097152" in body["failure"]["message"]
