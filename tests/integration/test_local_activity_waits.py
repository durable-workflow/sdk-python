"""The waits between the attempts of a local activity."""

from __future__ import annotations

import time
import uuid
from typing import Any

from durable_workflow import Client, Worker, activity, workflow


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
