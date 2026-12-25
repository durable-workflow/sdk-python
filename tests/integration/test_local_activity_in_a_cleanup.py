"""A local activity in the shield of a cancelled scope, against a real Server (sdk-python#749)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity
from tests.local_cleanup_workflows import LocalActivityAndTheCleanupTime, LocalActivityInACleanup

PREPARED = ["prepared_local_activities", "prepared_local_activity_groups"]


@activity.defn(name="refund")
async def refund(order: str) -> str:
    if order == "slow":
        await asyncio.sleep(5)
    return order + " refunded"


@activity.defn(name="note")
async def note(order: str) -> str:
    return order + " noted"


@pytest.mark.parametrize("capabilities", [[], PREPARED], ids=["default", "prepared"])
async def test_it_runs(server_url: str, server_token: str, capabilities: list[str]) -> None:
    queue = f"py-local-cleanup-{uuid.uuid4().hex[:8]}"
    # The cleanup time is 3 seconds: one activity takes longer, and one starts later.
    runs: list[tuple[type, list[Any], Any]] = [
        (LocalActivityInACleanup, ["one", "end"], "order-1 refunded"),
        (LocalActivityInACleanup, ["list", "end"], ["order-1 refunded", "order-2 refunded"]),
        (LocalActivityAndTheCleanupTime, ["slow", 0, False], {"refunded": "slow refunded", "noted": "slow noted"}),
        (LocalActivityAndTheCleanupTime, ["late", 4, False], {"refunded": "late refunded", "noted": "late noted"}),
    ]
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(
            client, task_queue=queue, workflows=[LocalActivityInACleanup, LocalActivityAndTheCleanupTime],
            activities=[refund, note], poll_timeout=2, capabilities=capabilities,
        )
        task = asyncio.create_task(worker.run())
        try:
            handles = [await client.start_workflow(
                workflow_type=cls.__workflow_name__, workflow_id=f"{queue}-{number}",  # type: ignore[attr-defined]
                task_queue=queue, input=arguments,
            ) for number, (cls, arguments, _) in enumerate(runs)]
            assert [await handle.result(timeout=60) for handle in handles] == [result for _, _, result in runs]
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
