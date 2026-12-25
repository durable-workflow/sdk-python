"""A scope's cleanup that outlasts its time, and a cancellation that comes after it (server#2054)."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity
from durable_workflow.errors import ServerError
from tests.late_scope_workflows import CleanupLongerThanItsTime, ScopeCancelledLate


@activity.defn(name="note")
async def note(order: str) -> str:
    return order + " noted"


class LateClient(Client):
    """The Server can't be reached for three seconds when the worker sends one of the two requests."""

    late: str
    until: float | None = None

    async def cancellation_scope_boundary_on_claim(self, *, phase: str, **claim: Any) -> Any:
        if phase == self.late:
            self.until = self.until or time.monotonic() + 3
            if time.monotonic() < self.until:
                raise ServerError(503, {"reason": "unavailable"})
        return await super().cancellation_scope_boundary_on_claim(phase=phase, **claim)


@asynccontextmanager
async def running(client: Client, cls: type, *arguments: Any) -> AsyncIterator[Any]:
    queue = f"py-late-scope-{uuid.uuid4().hex[:8]}"
    worker = Worker(client, task_queue=queue, workflows=[cls], activities=[note], poll_timeout=2)
    task = asyncio.create_task(worker.run())
    try:
        yield await client.start_workflow(
            workflow_type=cls.__workflow_name__, workflow_id=queue, task_queue=queue,  # type: ignore[attr-defined]
            input=["order-1", *arguments],
        )
    finally:
        await worker.stop()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_a_cleanup_goes_on_after_its_time(server_url: str, server_token: str) -> None:
    async with Client(server_url, token=server_token, namespace="default") as client, \
            running(client, CleanupLongerThanItsTime) as handle:
        result = await handle.result(timeout=60)
    assert result["noted"] == "order-1 noted"


@pytest.mark.parametrize("phase", ["prepare", "deliver"])
async def test_a_late_delivery(
    server_url: str, server_token: str, phase: str, caplog: pytest.LogCaptureFixture,
) -> None:
    async with LateClient(server_url, token=server_token, namespace="default") as client:
        client.late = phase
        protocol = (await client.get_cluster_info())["worker_protocol"]
        scopes = protocol["server_capabilities"]["cancellation_scopes"]
        with caplog.at_level(logging.WARNING, logger="durable_workflow"):
            async with running(client, ScopeCancelledLate, 1) as handle:
                if scopes.get("late_delivery") is True:
                    result = await handle.result(timeout=60)
                    assert result["noted"] == "order-1 noted"
                    assert 0 <= result["left"] <= 1
                    return
                for _ in range(100):
                    if "the scope's cleanup time is over" in caplog.text:
                        break
                    await asyncio.sleep(0.2)
                assert "the scope's cleanup time is over" in caplog.text
                assert (await handle.describe()).status in ("running", "waiting", "pending")
                await handle.terminate(reason="the Server takes no late delivery")
