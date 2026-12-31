"""Values the Server doesn't take by default (durable-workflow/.github#1060)."""

from __future__ import annotations

import json
from collections.abc import Generator
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow import Client, Worker, WorkflowStreamAppendItem, activity, serializer, workflow
from durable_workflow.errors import ActivityFailed
from durable_workflow.worker import _WORKFLOW_TASK_REPORT, _WorkflowTaskReport
from tests.applied_messages import applied
from tests.test_runtime_external_payload_transport import FakeRuntimePayloadServer

INFO = FakeRuntimePayloadServer(threshold_bytes=2 * 1024 * 1024, max_payload_bytes=64 * 1024 * 1024).cluster_info()
INFO["limits"] = {"max_payload_bytes": 2 * 1024 * 1024, "max_workflow_task_completion_bytes": 32 * 1024 * 1024}
INFO["namespace"]["external_payload_storage"].update(configured=False, enabled=False, status="unconfigured")
ran: list[int] = []
checkpoints: dict[str, list[str]] = {}  # the types of the commands by checkpoint ID: the Server takes each one once


@activity.defn(name="large.text")
async def text(size: int, fails: bool = False) -> str:
    ran.append(size)
    if fails:
        raise ValueError("it broke")
    return "x" * size


@activity.defn(name="large.beats")
async def beats() -> None:
    """Beats 400 times in the first attempt, and 1,200 times in the others."""
    attempt = activity.context().info.attempt_number
    for at in range(400 if attempt == 1 else 1_200):
        await activity.context().heartbeat({"at": at})
    if attempt < 3:
        raise ValueError("again")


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
        elif step == "beats":
            yield ctx.local_activity("large.beats", [], retry_policy={"max_attempts": 3})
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
    """Runs one workflow task, and returns the last request of the worker about it.

    This Server takes checkpoints, but has no history with them, so the task fails after one.
    """
    ran.clear()
    checkpoints.clear()
    sent: list[tuple[str, dict[str, Any]]] = []

    def serve(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/cluster/info":
            return httpx.Response(200, json=INFO)
        route, body = request.url.path.rsplit("/", 1)[1], json.loads(request.content)
        if route == "history":
            return httpx.Response(404, json={"reason": "task_not_found"})
        if route == "checkpoint":
            checkpoints[body["checkpoint_id"]] = [command["type"] for command in body["commands"]]
            return httpx.Response(200, json={
                **{key: value for key, value in body.items() if key != "commands"},
                "checkpointed": True, "reason": None, "task_id": "task", "workflow_run_id": "run",
                "next_sequence": body["start_sequence"] + len(body["commands"]),
            })
        sent.append((route, body))
        return httpx.Response(200, json={"recorded": True, "outcome": "completed"})

    async with Client("http://test", worker_token="worker", namespace="billing") as client:
        client._cluster_info = INFO
        client._http._transport = httpx.MockTransport(serve)
        worker = Worker(client, task_queue="queue", workflows=[LargeValues], activities=[text, length, beats])
        worker._renew_local_workflow_lease = AsyncMock(return_value=False)  # type: ignore[method-assign]
        task = {
            "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "workflow", "run_id": "run",
            "workflow_type": "large.values", "history_events": history or [],
            "arguments": serializer.envelope(arguments), "payload_codec": "avro",
        }
        report = _WORKFLOW_TASK_REPORT.set(_WorkflowTaskReport(task))
        try:
            await worker._run_workflow_task(task)
        finally:
            _WORKFLOW_TASK_REPORT.reset(report)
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
    path, _ = await run([[1_500_000] * 20])
    assert (path, ran, list(checkpoints.values())) == ("fail", [1_500_000] * 2, [["record_local_activity"] * 2])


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
    path, _ = await run([[], None, 1_000_000])
    assert (path, len(ran), list(checkpoints.values())) == ("fail", 2, [["record_local_activity"] * 2])


async def test_a_failed_task_records_what_ran_and_names_its_own_fault() -> None:
    path, body = await run([[10], 3_000_000])
    assert (path, body["failure"]["reason"], ran) == ("fail", "payload_encode_failed", [10])
    assert list(checkpoints.values()) == [["record_local_activity"]]


async def test_many_steps_are_recorded_before_the_next_local_activity() -> None:
    """The Server writes at most 5,000 events at once, and a local activity makes three."""
    path, _ = await run([[1] * 1_000])
    assert (path, len(ran), list(checkpoints.values())) == ("fail", 334, [["record_local_activity"] * 334])


async def test_the_newest_of_too_many_heartbeats_is_kept() -> None:
    """The Server takes 1,000 for all attempts together."""
    path, body = await run([[], None, 0, "beats"])
    attempts = body["commands"][0]["attempts"]
    assert (path, [len(attempt["heartbeats"]) for attempt in attempts]) == ("complete", [400, 600, 0])
    assert attempts[1]["heartbeats"][-1]["details"] == {"at": 1_199}


async def test_any_other_value_fails_the_task() -> None:
    path, body = await run([[], 3_000_000])
    assert (path, body["failure"]["reason"]) == ("fail", "payload_encode_failed")
    assert "over the Server's limit of 2097152" in body["failure"]["message"]
