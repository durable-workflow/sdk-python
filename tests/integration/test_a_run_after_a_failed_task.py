"""A run whose workflow task failed goes on by itself once a corrected worker is there, whatever the reason was."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, PayloadProtection, Worker, activity, workflow

pytest.importorskip("nacl")
KEY = PayloadProtection({"k1": b"1" * 32}, active_key_id="k1")
ANOTHER_KEY = PayloadProtection({"k2": b"2" * 32}, active_key_id="k2")


@activity.defn(name="ship")
def ship(order: str) -> str:
    return f"{order} shipped"


@workflow.defn(name="order")
class Order:
    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        yield ctx.start_timer(3)
        return (yield ctx.schedule_activity("ship", [order]))


@workflow.defn(name="order")
class OrderWithoutItsTimer:
    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        return (yield ctx.schedule_activity("ship", [order]))


@workflow.defn(name="order")
class OrderWithAnError:
    def run(self, ctx: workflow.WorkflowContext, order: str) -> Any:
        yield ctx.start_timer(3)
        return (yield ctx.schedule_activity("ship", [object()]))


@pytest.mark.parametrize(("first", "wrong", "wrong_key", "blocked"), [
    pytest.param(Order, OrderWithoutItsTimer, None, True, id="the history doesn't fit the code"),
    pytest.param(None, Order, ANOTHER_KEY, True, id="the start input can't be read"),
    pytest.param(Order, OrderWithAnError, None, False, id="an ordinary error"),
])
async def test_it_goes_on_without_a_repair(
    server_url: str, server_token: str, first: type | None, wrong: type, wrong_key: PayloadProtection | None,
    blocked: bool,
) -> None:
    name = f"py-goes-on-{uuid.uuid4().hex[:8]}"
    right_key = KEY if wrong_key else None

    async def serve(code: type, key: PayloadProtection | None, seconds: float) -> None:
        async with Client(server_url, token=server_token, namespace="default", payload_protection=key) as own:
            worker = Worker(own, task_queue=name, workflows=[code], activities=[ship], poll_timeout=1)
            task = asyncio.create_task(worker.run())
            await asyncio.sleep(seconds)
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async with Client(server_url, token=server_token, namespace="default", payload_protection=right_key) as client:
        # The first worker takes the run as far as its timer, if the fault needs a history.
        if first is not None:
            await asyncio.gather(serve(first, right_key, 2), start(client, name))
        else:
            await start(client, name)
        await serve(wrong, wrong_key, 5)
        failed = await client._request("GET", f"/workflows/{name}")
        assert failed["status"] not in ("completed", "failed")
        attention = failed["task_attention"]
        assert attention["reason"] == "workflow_replay_blocked" if blocked else attention is None, attention

        corrected = asyncio.create_task(serve(Order, right_key, 90))
        try:
            assert await client.get_workflow_handle(name).result(timeout=80) == "order 1 shipped"
        finally:
            corrected.cancel()
            await asyncio.gather(corrected, return_exceptions=True)
        history = (await client.get_history(name, failed["run_id"]))["events"]
        assert [event["event_type"] for event in history if event["event_type"] == "RepairRequested"] == []


async def start(client: Client, name: str) -> None:
    await asyncio.sleep(0.5)
    await client.start_workflow(workflow_type="order", workflow_id=name, task_queue=name, input=["order 1"])
