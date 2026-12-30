"""A scope's cancellation reaches every step in it, also one that nobody awaits (sdk-python#785, .github#1046)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity
from durable_workflow.errors import WorkflowFailed
from tests.left_open_workflows import Late, LeavesAStepOpen, SlowToStop


@activity.defn(name="late")
async def late() -> str:
    for _ in range(200):
        await activity.context().heartbeat()
        await asyncio.sleep(0.1)
    return "late"


@activity.defn(name="after")
async def after(seconds: int) -> str:
    await asyncio.sleep(seconds)
    return "ended"


@pytest.mark.parametrize("then", ["step", "end", "fail", "await"])
@pytest.mark.parametrize("kind", ["child", "slow", "activity"])
@pytest.mark.parametrize("left", ["race", "list"])
async def test_a_scope_cancels_the_steps_that_nobody_awaits(
    server_url: str, server_token: str, left: str, kind: str, then: str,
) -> None:
    if left == "list" and then == "await":
        pytest.skip("a list has no handle for its members")
    queue = f"py-left-open-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(
            client, task_queue=queue, workflows=[LeavesAStepOpen, Late, SlowToStop], activities=[late, after],
            poll_timeout=2,
        )
        task = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(
                workflow_type="leaves-a-step-open", workflow_id=queue, task_queue=queue, input=[left, kind, then],
            )
            if then == "fail":
                with pytest.raises(WorkflowFailed):
                    await handle.result(timeout=30)
            else:
                assert await handle.result(timeout=30) == ("cancelled" if then == "await" else "ended")
            events: list[dict[str, Any]] = (await client.get_history(queue, handle.run_id))["events"]
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    kinds = [event["event_type"] for event in events]
    stopped = kinds.index("ChildCancellationRequested" if kind != "activity" else "ActivityCancelled")
    # The step stops while the workflow's next step runs, or before the run ends.
    end = kinds.index("WorkflowFailed" if then == "fail" else "WorkflowCompleted")
    limit = kinds.index("ActivityCompleted") if then in {"step", "await"} and kind != "slow" else end
    assert max(stopped, kinds.index("CancellationScopeDelivered")) < limit, kinds


async def test_a_shield_holds_back_the_runs_cancellation_from_a_step_left_open(
    server_url: str, server_token: str,
) -> None:
    """The scope is over, but its step is still awaited in the shield. It runs to its end."""
    queue = f"py-left-open-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[LeavesAStepOpen, Late], activities=[], poll_timeout=2)
        task = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(
                workflow_type="leaves-a-step-open", workflow_id=queue, task_queue=queue,
                input=["race", "child", "shield"],
            )

            async def kinds() -> list[str]:
                return [event["event_type"] for event in (await client.get_history(queue, handle.run_id))["events"]]

            async with asyncio.timeout(20):
                while (await kinds()).count("TimerScheduled") < 2:
                    await asyncio.sleep(0.1)
            await client.cancel_workflow(queue)
            assert await handle.result(timeout=30) == "late"
            assert "CancellationScopeDelivered" not in await kinds()
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
