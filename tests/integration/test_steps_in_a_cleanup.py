"""Steps in the cleanup of a cancelled scope, against a real Server (sdk-python#751)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

from durable_workflow import Client, Worker, activity
from tests.mixed_cleanup_workflows import Noted, StepsInACleanup

ACTIVITY, CHILD = "order-1 noted", "order-1 by a child"
RUNS: list[tuple[list[Any], Any]] = [
    ([["timer", "activity"], False], [None, ACTIVITY]),
    ([["child", "timer"], False], [CHILD, None]),
    ([["timer", "local", "activity"], False], [None, ACTIVITY, ACTIVITY]),
    # A scope around the cancelled one is open.
    (["activity", True], ACTIVITY),
    (["child", True], CHILD),
    (["condition", True], False),
    (["selection", True], "work"),
    ([["timer", "activity", "child"], True], [None, ACTIVITY, CHILD]),
]


@activity.defn(name="note")
async def note(order: str) -> str:
    return order + " noted"


async def test_they_run(server_url: str, server_token: str) -> None:
    queue = f"py-cleanup-steps-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(
            client, task_queue=queue, workflows=[StepsInACleanup, Noted], activities=[note], poll_timeout=2,
            capabilities=["prepared_local_activities", "prepared_local_activity_groups"],
        )
        task = asyncio.create_task(worker.run())
        try:
            handles = [await client.start_workflow(
                workflow_type="tests.replay.steps-in-a-cleanup", workflow_id=f"{queue}-{number}", task_queue=queue,
                input=arguments,
            ) for number, (arguments, _) in enumerate(RUNS)]
            assert [(await handle.result(timeout=60))["cleaned"] for handle in handles] == [
                cleaned for _, cleaned in RUNS]
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
