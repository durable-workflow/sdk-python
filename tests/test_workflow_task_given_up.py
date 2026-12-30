"""A worker that can't go on with a workflow task says so on the run (sdk-python#794)."""
from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest

from durable_workflow import Client, Worker, activity, serializer, workflow
from durable_workflow.errors import ExternalPayloadError
from durable_workflow.workflow import LocalActivityExecutionAborted, WorkflowClaimLost


@activity.defn(name="tests.given-up.local")
def local() -> int:
    return 1


def _local(ctx: Any, **options: Any) -> Any:
    return ctx.local_activity("tests.given-up.local", [], **options)


STEPS = {
    "a local activity in ctx.parallel": (
        lambda ctx: ctx.parallel([_local(ctx)]), "ctx.parallel() can't hold local activities",
    ),
    "a local activity in ctx.select": (
        lambda ctx: ctx.select([_local(ctx), ctx.start_timer(1)]), "ctx.select() doesn't support local activities",
    ),
    "a list of both kinds": (lambda ctx: [_local(ctx), ctx.start_timer(1)], "prepared_local_activity_groups"),
    "a policy for a local activity": (
        lambda ctx: _local(ctx, cancellation_policy="try_cancel"), "capabilities=['prepared_local_activities']",
    ),
    "a group that waits for a cancellation": (
        lambda ctx: ctx.parallel(
            [ctx.schedule_activity("a", [], cancellation_policy="wait_cancellation_completed")],
            on_failure="cancel_remaining",
        ),
        "wait_cancellation_completed",
    ),
}


@workflow.defn(name="tests.given-up")
class GivenUp:
    def run(self, ctx: Any, step: str) -> Any:
        yield STEPS[step][0](ctx)


@pytest.fixture
def client() -> AsyncMock:
    mock = AsyncMock(spec=Client)
    mock.namespace = "default"
    mock.heartbeat_workflow_task.side_effect = lambda **task: {**task, "renewed": True}
    return mock


def _worker(client: AsyncMock) -> Worker:
    return Worker(client, task_queue="queue", workflows=[GivenUp], activities=[local], worker_id="worker")


def _task(step: str = "a list of both kinds") -> dict[str, Any]:
    return {
        "task_id": "task", "workflow_id": "workflow", "run_id": "run", "workflow_type": "tests.given-up",
        "workflow_task_attempt": 2, "history_events": [], "payload_codec": "avro",
        "arguments": serializer.encode([step], codec="avro"),
    }


@pytest.mark.parametrize("step", STEPS)
async def test_a_step_that_this_worker_cant_run_fails_the_task_with_the_reason(client: AsyncMock, step: str) -> None:
    assert await _worker(client)._run_workflow_task(_task(step)) is None
    [report] = [call.kwargs for call in client.fail_workflow_task.await_args_list]
    assert STEPS[step][1] in report["message"]
    # The reason keeps the Server from taking the text for a failed replay.
    assert (report["workflow_task_attempt"], report["failure_reason"]) == (2, "workflow_task_aborted")
    client.complete_workflow_task.assert_not_awaited()


async def test_a_payload_that_cant_be_stored_fails_the_task(client: AsyncMock) -> None:
    worker = _worker(client)
    await worker._give_up_workflow_task("task", 1, ExternalPayloadError("the storage refused the payload"))
    assert client.fail_workflow_task.await_args.kwargs["message"] == "the storage refused the payload"


@pytest.mark.parametrize("error, running", [
    (WorkflowClaimLost("worker shutdown abandoned its local workflow claim"), False),
    (LocalActivityExecutionAborted("prepared local activity operation was refused"), True),
])
async def test_a_task_is_left_alone_if_its_claim_is_gone_or_its_local_activity_may_still_run(
    client: AsyncMock, error: Exception, running: bool,
) -> None:
    worker = _worker(client)
    if running:
        worker._abandoned_prepared_local_claims.add("task")
    await worker._give_up_workflow_task("task", 1, error)
    client.fail_workflow_task.assert_not_awaited()
