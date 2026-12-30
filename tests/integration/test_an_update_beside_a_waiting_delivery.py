"""An update cancels a scope while the delivery to another one waits for a child to stop."""

from __future__ import annotations

import asyncio
import logging
import uuid

import pytest

from durable_workflow import Client, Worker
from tests.integration.test_a_scope_cancelled_beside_an_update import serving
from tests.left_open_workflows import SlowToStop


@pytest.mark.parametrize("cache", [0, 100])
async def test_the_update_is_answered_after_the_delivery(
    server_url: str, server_token: str, caplog: pytest.LogCaptureFixture, cache: int,
) -> None:
    queue = f"py-beside-{uuid.uuid4().hex[:8]}"
    caplog.set_level(logging.WARNING, "durable_workflow")
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle = await client.start_workflow(
            workflow_type="cancels-its-scope", workflow_id=queue, task_queue=queue, input=["child"])

        async def kinds() -> list[str]:
            return [event["event_type"] for event in (await client.get_history(queue, handle.run_id))["events"]]

        async def recorded(kind: str, times: int) -> None:
            for _ in range(150):
                if (await kinds()).count(kind) == times:
                    return
                await asyncio.sleep(0.1)
            raise AssertionError(f"no {kind} in {await kinds()}")

        async with serving(client, queue, cache):
            await recorded("TimerScheduled", 2)
            await client.update_workflow(queue, "cancel", args=["inner"], wait_for="completed")
            await recorded("CancellationScopeDeliveryPrepared", 1)
            await client.update_workflow(queue, "cancel", args=["outer"], wait_for="accepted")
            # This one cancels nothing, so it doesn't wait for the child.
            reply = await client.update_workflow(queue, "ask", args=[1], wait_for="completed", wait_timeout_seconds=5)
            assert reply["result"] == 1
            assert "CancellationScopeDelivered" not in await kinds()
            child = Worker(client, task_queue=f"{queue}-child", workflows=[SlowToStop], activities=[], poll_timeout=1)
            running = asyncio.create_task(child.run())
            try:
                assert await handle.result(timeout=30) == ["after", 1]
            finally:
                await child.stop()
                await asyncio.gather(running, return_exceptions=True)
        assert (await kinds()).count("UpdateCompleted") == 3
    assert [record.message for record in caplog.records if record.name.startswith("durable_workflow")] == []
