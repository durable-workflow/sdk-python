"""A local activity in ``ctx.cancellation_shield()`` ends, although the run is cancelled meanwhile."""

from __future__ import annotations

from collections.abc import Callable, Generator
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow
from durable_workflow.errors import CancellationScopeNotSupported
from durable_workflow.workflow import LocalActivityCancelled, RecordLocalActivity

REQUEST = {
    "request_id": "request", "requested_at": "2026-01-01T00:00:00Z", "cleanup_deadline_at": "2026-01-01T00:10:00Z",
}


def replay(
    step: Callable[[workflow.WorkflowContext], Any], *, shield: bool, prepared: bool = True,
) -> workflow.ReplayOutcome:
    @workflow.defn(name="tests.shield")
    class Shielded:
        def run(self, ctx: workflow.WorkflowContext) -> Generator[Any, Any, Any]:
            if not shield:
                return (yield step(ctx))
            with ctx.cancellation_shield():
                return (yield step(ctx))

    return workflow.replay(
        Shielded, [], [], workflow_id="workflow", run_id="run", payload_codec="avro",
        prepare_local_activities=prepared, prepare_local_activity_groups=prepared,
    )


@pytest.mark.parametrize(("step", "count"), [
    (lambda ctx: ctx.local_activity("tidy", []), 1),
    (lambda ctx: [ctx.local_activity("tidy", []), ctx.local_activity("tidy", [])], 2),
])
def test_it_runs_with_the_task(step: Callable[[workflow.WorkflowContext], Any], count: int) -> None:
    outcome = replay(step, shield=True)
    assert (outcome.prepared_local_activity, outcome.prepared_local_activity_group) == (None, None)
    assert [type(command) for command in outcome.commands] == [RecordLocalActivity] * count
    outcome = replay(step, shield=False)
    assert outcome.prepared_local_activity is not None or outcome.prepared_local_activity_group is not None


@pytest.mark.parametrize("prepared", [False, True])
def test_a_list_with_another_step_is_refused_at_the_call(prepared: bool) -> None:
    def step(ctx: workflow.WorkflowContext) -> Any:
        return [ctx.local_activity("tidy", []), ctx.start_timer(1)]

    with pytest.raises(CancellationScopeNotSupported, match="a list of their own"):
        replay(step, shield=True, prepared=prepared)
    if prepared:
        assert replay(step, shield=False).prepared_local_activity_group is not None


@pytest.mark.parametrize("shield", [False, True])
@pytest.mark.parametrize("group", [False, True])
async def test_only_without_a_shield_it_learns_of_the_cancellation(shield: bool, group: bool) -> None:
    attempts = 0

    @activity.defn(name="tidy")
    async def tidy() -> str:
        nonlocal attempts
        attempts += 1
        await activity.context().heartbeat()
        if attempts == 1:
            raise RuntimeError("once more")
        return "tidied"

    async with Client("http://test", worker_token="worker") as client:
        worker = Worker(client, task_queue="queue", activities=[tidy])
        task: dict[str, Any] = {"task_id": "task", "workflow_task_attempt": 1}

        async def renew(task: dict[str, Any]) -> bool:
            if attempts:
                task["cancellation_request"] = REQUEST
            return worker._newly_cancelled(task)

        worker._renew_local_workflow_lease = renew  # type: ignore[method-assign]
        command = replay(lambda ctx: ctx.local_activity("tidy", [], retry_policy={"max_attempts": 2}),
                         shield=True).commands[0]
        assert isinstance(command, RecordLocalActivity)
        command._shielded = shield

        async def run() -> Any:
            if group:
                return (await worker._execute_local_group(task, [command], payload_codec="avro"))[0]
            return await worker._execute_local_activity(task, command, payload_codec="avro")

        if shield:
            assert await run() == "tidied"
        else:
            with pytest.raises(LocalActivityCancelled):
                await run()
        assert attempts == 1 + shield
