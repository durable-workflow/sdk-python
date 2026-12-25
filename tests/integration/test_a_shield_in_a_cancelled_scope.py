"""The steps of a shield finish before the scope's cancellation arrives (sdk-python#756)."""

from __future__ import annotations

import asyncio
import uuid

import pytest

from durable_workflow import Client, Worker
from tests.shielded_refund_workflows import RefundsInAShield, slow_refund


@pytest.mark.parametrize("cleanup_time", [30, 2])
async def test_the_refunds_in_a_shield_finish(server_url: str, server_token: str, cleanup_time: int) -> None:
    queue = f"py-shielded-refund-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        protocol = (await client.get_cluster_info())["worker_protocol"]
        late = protocol["server_capabilities"].get("cancellation_scopes", {}).get("late_delivery")
        if cleanup_time == 2 and late is not True:
            pytest.skip("this Server takes no scope delivery after the scope's cleanup time")
        worker = Worker(client, task_queue=queue, workflows=[RefundsInAShield], activities=[slow_refund])
        running = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(
                workflow_type="tests.replay.refunds-in-a-shield", workflow_id=queue, task_queue=queue,
                input=[cleanup_time],
            )
            seen = await handle.result(timeout=60)
        finally:
            await worker.stop()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    assert seen == ["refunded order-1", "refunded order-2", "scope cancelled"]
