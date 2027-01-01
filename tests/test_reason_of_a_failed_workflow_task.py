"""A failed workflow task says by its reason whether the code differs from the history."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from durable_workflow import Client, Worker, serializer, workflow
from durable_workflow.errors import NonDeterministicReplayError


@workflow.defn(name="waits")
class Waits:
    def run(self, ctx: workflow.WorkflowContext):
        yield ctx.sleep(5)


@workflow.defn(name="sends-what-nothing-can-encode")
class SendsWhatNothingCanEncode:
    def run(self, ctx: workflow.WorkflowContext):
        yield ctx.upsert_search_attributes({"state": object()})


ANOTHER_STEP = [{
    "event_type": "ActivityScheduled",
    "payload": {"sequence": 1, "activity_type": "charge", "activity_execution_id": "a1"},
}]


UNREADABLE = {"codec": "avro", "blob": "/////w=="}


@pytest.mark.parametrize(("definition", "task", "failure_type", "reason"), [
    (Waits, {"history_events": ANOTHER_STEP}, "NonDeterministicReplayError", "workflow_nondeterministic"),
    (SendsWhatNothingCanEncode, {}, "RefusedCall", "workflow_task_failure"),
    (Waits, {"arguments": UNREADABLE}, "ValueError", "payload_type_mismatch"),
    (Waits, {"payload_codec": "json"}, "ValueError", "payload_type_mismatch"),
    (Waits, {"workflow_type": "nobody's"}, None, "workflow_task_failure"),
])
async def test_the_reason_tells_a_difference_from_history_from_an_ordinary_error(
    definition: type, task: dict[str, Any], failure_type: str | None, reason: str,
) -> None:
    requests: list[httpx.Request] = []
    async with Client("http://test", worker_token="worker") as client:
        client._cluster_info = {}
        client._http._transport = httpx.MockTransport(
            lambda request: requests.append(request) or httpx.Response(200, json={"recorded": True}),
        )
        worker = Worker(client, task_queue="q", workflows=[definition])
        await worker._dispatch_workflow_task({
            "task_id": "task", "workflow_task_attempt": 1, "workflow_id": "wf", "run_id": "run",
            "workflow_type": definition.__workflow_name__, "history_events": [],
            "arguments": serializer.envelope([]), "payload_codec": "avro", **task,
        })

    (request,) = [request for request in requests if request.url.path.endswith("/fail")]
    failure = json.loads(request.content)["failure"]
    assert (failure.get("type"), failure["reason"]) == (failure_type, reason)


def test_a_reason_of_its_own_stays() -> None:
    error = NonDeterministicReplayError(1, "timer", ["ActivityScheduled"], reason="recorded_command_detail_mismatch")
    assert error.reason == "recorded_command_detail_mismatch"
