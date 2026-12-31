"""Steps that are only too much together fail the task, and the run goes on with corrected code (.github#1061)."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow

runs: dict[str, int] = {}


@activity.defn(name="count")
def count(key: str, size: int) -> str:
    runs[key] = runs.get(key, 0) + 1
    return "x" * size


@activity.defn(name="take")
def take(text: str) -> int:
    return len(text)


@workflow.defn(name="too-much-in-one-task")
class TooMuch:
    def run(self, ctx: workflow.WorkflowContext, run: str, form: str) -> Any:
        yield ctx.local_activity("count", [run, 10])
        if form == "arguments":
            yield [ctx.schedule_activity("take", ["x" * 1_400_000]) for _ in range(20)]
        for number in range(5_100 if form == "events" else 0):
            yield ctx.side_effect(lambda number=number: number)
        return "not corrected"


@workflow.defn(name="too-much-in-one-task")
class Corrected:
    def run(self, ctx: workflow.WorkflowContext, run: str, form: str) -> Any:
        yield ctx.local_activity("count", [run, 10])
        return (yield ctx.schedule_activity("take", ["corrected"]))


@workflow.defn(name="large-local-results")
class LargeLocalResults:
    def run(self, ctx: workflow.WorkflowContext, run: str, members: int, size: int) -> Any:
        results = yield [ctx.local_activity("count", [f"{run}-{number}", size]) for number in range(members)]
        return sum(map(len, results))


@asynccontextmanager
async def working(client: Client, queue: str, code: type) -> Any:
    worker = Worker(client, task_queue=queue, workflows=[code], activities=[count, take], poll_timeout=2)
    task = asyncio.create_task(worker.run())
    try:
        yield
    finally:
        await worker.stop()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("form, says", [("arguments", "33554432 bytes"), ("events", "5000 history events")])
async def test_the_run_goes_on_with_corrected_code(
    server_url: str, server_token: str, form: str, says: str, caplog: pytest.LogCaptureFixture,
) -> None:
    queue = f"py-much-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle = await client.start_workflow(
            workflow_type="too-much-in-one-task", workflow_id=queue, task_queue=queue, input=[queue, form],
        )
        async with working(client, queue, TooMuch):
            for _ in range(60):
                if "workflow_task_completion_refused, fault 1" in caplog.text:
                    break
                await asyncio.sleep(0.5)
        assert says in caplog.text
        assert (await client.describe_workflow(queue)).status not in {"completed", "failed"}
        async with working(client, queue, Corrected):
            assert await client.get_result(handle, timeout=60) == len("corrected")
    assert runs[queue] == 1


@pytest.mark.parametrize("members, size", [(22, 1_500_000), (1_000, 1)])
async def test_a_group_of_local_activities_may_outgrow_one_completion(
    server_url: str, server_token: str, members: int, size: int,
) -> None:
    queue = f"py-group-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        async with working(client, queue, LargeLocalResults):
            handle = await client.start_workflow(
                workflow_type="large-local-results", workflow_id=queue, task_queue=queue, input=[queue, members, size],
            )
            assert await client.get_result(handle, timeout=60) == members * size
        events = (await client.get_history(queue, handle.run_id))["events"]
    assert [runs[f"{queue}-{number}"] for number in range(members)] == [1] * members
    assert "WorkflowTaskFailed" not in [event["event_type"] for event in events]
