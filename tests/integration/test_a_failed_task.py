"""A task that fails comes again. The local activities that ran in it don't (durable-workflow/.github#1052)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow

runs: dict[str, int] = {}


@activity.defn(name="charge")
def charge(run: str) -> int:
    runs[run] = runs.get(run, 0) + 1
    return runs[run]


@workflow.defn(name="fails-after-local-activities")
class FailsAfterLocalActivities:
    def run(self, ctx: workflow.WorkflowContext, run: str, form: str) -> Any:
        if form == "list":
            yield [ctx.local_activity("charge", [run]), ctx.local_activity("charge", [run])]
        else:
            yield ctx.local_activity("charge", [run])
            yield ctx.local_activity("charge", [run])
        if form == "never yielded":
            ctx.schedule_activity("charge", [run])
        if form == "argument":
            yield ctx.schedule_activity("charge", [object()])
        if form == "no command":
            yield object()
        return object() if form in {"result", "list"} else "went on"


@pytest.mark.parametrize("form", ["never yielded", "argument", "no command", "result", "list"])
async def test_a_task_that_fails_runs_no_local_activity_again(server_url: str, server_token: str, form: str) -> None:
    queue = f"py-failed-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[FailsAfterLocalActivities], activities=[charge],
                        poll_timeout=2)
        task = asyncio.create_task(worker.run())
        try:
            await client.start_workflow(
                workflow_type="fails-after-local-activities", workflow_id=queue, task_queue=queue, input=[queue, form],
            )
            await asyncio.sleep(9)
        finally:
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        run = await client.describe_workflow(queue)
    assert (runs[queue], run.status == "completed") == (2, False), run.status
