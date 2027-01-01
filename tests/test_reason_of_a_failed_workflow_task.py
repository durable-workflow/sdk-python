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


@pytest.mark.parametrize(("definition", "history", "failure_type", "reason"), [
    (Waits, ANOTHER_STEP, "NonDeterministicReplayError", "workflow_nondeterministic"),
    (SendsWhatNothingCanEncode, [], "TypeError", "workflow_task_failure"),
])
async def test_the_reason_tells_a_difference_from_history_from_an_ordinary_error(
    definition: type, history: list[dict[str, Any]], failure_type: str, reason: str,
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
            "workflow_type": definition.__workflow_name__, "history_events": history,
            "arguments": serializer.envelope([]), "payload_codec": "avro",
        })

    (request,) = [request for request in requests if request.url.path.endswith("/fail")]
    failure = json.loads(request.content)["failure"]
    assert (failure["type"], failure["reason"]) == (failure_type, reason)


def test_a_reason_of_its_own_stays() -> None:
    error = NonDeterministicReplayError(1, "timer", ["ActivityScheduled"], reason="recorded_command_detail_mismatch")
    assert error.reason == "recorded_command_detail_mismatch"
