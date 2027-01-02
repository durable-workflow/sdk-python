"""The waits between the attempts of a local activity."""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow
from durable_workflow.errors import ServerError


@workflow.defn(name="tests.python-local-waits")
class LocalWaits:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        # The last wait counts for all attempts that follow.
        return (yield ctx.local_activity(
            "tests.python-local-waits", [], retry_policy={"max_attempts": 4, "backoff_seconds": [1, 2]},
        ))


async def test_a_local_activity_waits_before_each_attempt(server_url: str, server_token: str) -> None:
    started: list[float] = []

    @activity.defn(name="tests.python-local-waits")
    async def attempt() -> int:
        started.append(time.monotonic())
        if len(started) < 4:
            raise RuntimeError("not yet")
        return activity.context().info.attempt_number

    queue = f"py-local-waits-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[LocalWaits], activities=[attempt])
        handle = await client.start_workflow(
            workflow_type="tests.python-local-waits", workflow_id=queue, task_queue=queue, input=[],
        )
        await worker.run_until(workflow_id=queue, timeout=45)
        await worker.stop()
        assert await handle.result(timeout=10) == 4
        events = [event async for event in handle.iter_history()]
    waits = [later - earlier for earlier, later in zip(started[:-1], started[1:], strict=True)]
    assert all(wait > asked - 0.01 for wait, asked in zip(waits, [1, 2, 2], strict=True)), waits
    assert [event["payload"]["retry_backoff_seconds"] for event in events
            if event["event_type"] == "ActivityRetryScheduled"] == [1, 2, 2]


@workflow.defn(name="tests.python-local-early")
class AnotherStepEnds:
    def run(self, ctx: workflow.WorkflowContext) -> Any:
        yield ctx.select({"timer": ctx.start_timer(1), "other": ctx.schedule_activity("tests.python-local-other", [])})
        return (yield ctx.local_activity(
            "tests.python-local-early", [], retry_policy={"max_attempts": 2, "backoff_seconds": [3]},
            cancellation_policy="try_cancel",
        ))


async def test_another_steps_end_does_not_hurry_the_next_attempt(
    server_url: str, server_token: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    started: list[float] = []
    refusals: list[str | None] = []
    running = asyncio.Event()

    @activity.defn(name="tests.python-local-other")
    async def other() -> None:
        await running.wait()

    @activity.defn(name="tests.python-local-early")
    async def attempt() -> int:
        started.append(time.monotonic())
        if len(started) == 1:
            running.set()
            await asyncio.sleep(1)  # The other step ends meanwhile, and the Server gives a task for it.
            raise RuntimeError("not yet")
        return activity.context().info.attempt_number

    queue = f"py-local-early-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        ask = client.prepared_local_activity_operation

        async def noted(**request: Any) -> Any:
            try:
                return await ask(**request)
            except ServerError as error:
                refusals.append(error.reason())
                raise

        monkeypatch.setattr(client, "prepared_local_activity_operation", noted)
        worker = Worker(client, task_queue=queue, workflows=[AnotherStepEnds], activities=[attempt, other])
        handle = await client.start_workflow(
            workflow_type="tests.python-local-early", workflow_id=queue, task_queue=queue, input=[],
        )
        await worker.run_until(workflow_id=queue, timeout=45)
        await worker.stop()
        assert await handle.result(timeout=10) == 2
        types = [event["event_type"] async for event in handle.iter_history()]
    assert refusals == ["local_activity_retry_not_due"]
    assert "WorkflowTaskFailed" not in types
    assert 3.9 < started[1] - started[0] < 8  # one second of work, and the three of the wait
