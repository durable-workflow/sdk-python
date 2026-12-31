"""`iter_workflows()` and `iter_history()` read on over the end of a page."""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from durable_workflow import Client


class PageCountingClient(Client):
    pages = 0

    async def list_workflows(self, **options: Any) -> Any:
        self.pages += 1
        return await super().list_workflows(**options)

    async def get_history(self, workflow_id: str, run_id: str, **options: Any) -> Any:
        self.pages += 1
        return await super().get_history(workflow_id, run_id, **options)


async def test_the_iterators_give_every_item_once(server_url: str, server_token: str) -> None:
    kind = f"tests.pages.{uuid.uuid4().hex[:8]}"
    async with PageCountingClient(server_url, token=server_token, namespace="default") as client:
        for number in range(5):
            handle = await client.start_workflow(
                workflow_type=kind, workflow_id=f"{kind}-{number}", task_queue=kind, input=[],
            )
            await client.cancel_workflow(handle.workflow_id)
        running = await client.start_workflow(
            workflow_type=kind, workflow_id=f"{kind}-running", task_queue=kind, input=[],
        )

        chosen: dict[str, Any] = {"workflow_type": kind, "status": "failed"}
        whole = await client.list_workflows(**chosen, page_size=200)
        assert whole.next_page_token is None
        assert {item.workflow_id for item in whole.executions} == {f"{kind}-{number}" for number in range(5)}
        client.pages = 0
        assert [item async for item in client.iter_workflows(**chosen, page_size=2)] == whole.executions
        assert client.pages == 3

        history = await client.get_history(handle.workflow_id, handle.run_id or "", page_size=200)
        events = history["events"]
        assert len(events) >= 3
        client.pages = 0
        assert [event async for event in handle.iter_history(page_size=1)] == events
        assert client.pages == len(events)

        # The iterator reads a page only if someone asks for its items, and goes on from any page.
        client.pages = 0
        iterator = client.iter_workflows(**chosen, page_size=2)
        assert client.pages == 0
        await anext(iterator)
        await iterator.aclose()
        assert client.pages == 1
        first = await client.list_workflows(**chosen, page_size=2)
        rest = client.iter_workflows(**chosen, page_size=2, next_page_token=first.next_page_token)
        assert [item async for item in rest] == whole.executions[2:]

        # A token belongs to its namespace.
        iterator = client.iter_workflows(**chosen, page_size=1)
        await anext(iterator)
        client.namespace = "other"
        with pytest.raises(RuntimeError, match="namespace changed"):
            await anext(iterator)
        client.namespace = "default"
        await client.terminate_workflow(running.workflow_id)
