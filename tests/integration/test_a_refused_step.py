"""A local activity doesn't run behind a step that the Server refuses (.github#1089)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

from durable_workflow import Client, Worker
from tests.step_before_a_local_activity_workflow import (
    RAN,
    StepBeforeALocalActivity,
    WithAStageThatIsTooLong,
    note,
)
from tests.worker_observation import stop_and_drain


async def test_a_local_activity_runs_once_behind_a_step_that_was_refused(server_url: str, server_token: str) -> None:
    queue = f"refused-step-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:

        async def described() -> dict[str, Any]:
            return dict(await client._request("GET", f"/workflows/{queue}"))

        handle = await client.start_workflow(
            workflow_type="tests.replay.step-before-a-local-activity", task_queue=queue, workflow_id=queue,
            input=[queue],
        )
        worker = Worker(client, task_queue=queue, workflows=[WithAStageThatIsTooLong], activities=[note])
        runner = asyncio.create_task(worker.run())
        try:
            for _ in range(150):
                attention = (await described()).get("task_attention") or {}
                if (attention.get("consecutive") or 0) >= 2:
                    break
                await asyncio.sleep(0.2)
        finally:
            await stop_and_drain([worker], [runner])
        assert "Search attribute [Stage]" in attention["message"]
        assert queue not in RAN

        worker = Worker(client, task_queue=queue, workflows=[StepBeforeALocalActivity], activities=[note])
        runner = asyncio.create_task(worker.run())
        try:
            assert await handle.result(timeout=30) == f"{queue} again noted"
        finally:
            await stop_and_drain([worker], [runner])
        assert [ran for ran in RAN if ran.startswith(queue)] == [queue, f"{queue} again"]
