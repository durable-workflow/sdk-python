"""The run is cancelled in a scope, and the code around the scope cleans up without a shield (.github#904)."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from pathlib import Path
from typing import Any

from durable_workflow import Client, Worker, activity
from tests.around_scope_workflow import FORMS, AroundScope, Waits

OPENED = {"TimerScheduled", "ActivityScheduled", "ChildWorkflowScheduled", "ConditionWaitOpened"}


async def test_the_cleanup_runs_without_a_shield(server_url: str, server_token: str) -> None:
    queue = f"py-around-scope-{uuid.uuid4().hex[:8]}"
    reports: dict[str | None, list[str]] = {}

    @activity.defn(name="after")
    async def after(what: str) -> str:
        return what

    @activity.defn(name="report")
    async def report(seen: list[str]) -> None:
        reports[activity.context().info.workflow_id] = seen

    async def run(client: Client, form: str, steps: int) -> tuple[list[str], list[str]]:
        handle = await client.start_workflow(
            workflow_type="tests.around-scope", workflow_id=f"{queue}-{form.replace(' ', '-')}", task_queue=queue,
            input=[form],
        )

        async def history() -> list[dict[str, Any]]:
            return [event async for event in handle.iter_history()]

        while sum(event["event_type"] in OPENED for event in await history()) < steps:
            await asyncio.sleep(0.2)
        await asyncio.sleep(1.5)
        await client.cancel_workflow(handle.workflow_id)
        while (await handle.describe()).status not in ("cancelled", "failed", "completed"):
            await asyncio.sleep(0.2)
        events = await history()
        # This is how tests/fixtures/around_scope was recorded.
        if folder := os.environ.get("DURABLE_WORKFLOW_RECORD_HISTORIES"):
            path = Path(folder) / f"{form.replace(' ', '-')}.json"  # noqa: ASYNC240
            run = (await handle.describe()).run_id
            path.write_text(json.dumps((await client.export_history(handle.workflow_id, run))["history_events"]) + "\n")
        return [event["payload"]["call_kind"] for event in events
                if event["event_type"] == "CooperativeCancellationDelivered"], reports.get(handle.workflow_id, [])

    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(
            client, task_queue=queue, workflows=[AroundScope, Waits], activities=[after, report], poll_timeout=2,
        )
        task = asyncio.create_task(worker.run())
        try:
            results = await asyncio.wait_for(
                asyncio.gather(*(run(client, form, steps) for form, (_, _, steps) in FORMS.items())), timeout=80)
            assert dict(zip(FORMS, results, strict=True)) == {
                form: ([call], seen) for form, (call, seen, _) in FORMS.items()}
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
