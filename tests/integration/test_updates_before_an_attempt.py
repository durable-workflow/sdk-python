"""Updates arrive during the first attempt of a local activity. They're answered before the next one starts."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow


@activity.defn(name="tests.python-asked")
async def slow() -> int:
    await asyncio.sleep(2)
    if activity.context().info.attempt_number == 1:
        raise RuntimeError("not yet")
    return activity.context().info.attempt_number


@workflow.defn(name="tests.python-asked")
class Asked:
    def __init__(self) -> None:
        self.asked: list[str] = []

    def run(self, ctx: workflow.WorkflowContext, form: str) -> Any:
        self.ctx = ctx

        def body(scope: workflow.CancellationScope) -> Any:
            self.scope_id = scope.scope_id
            yield ctx.select({"open": ctx.schedule_activity("never", [], queue="nobody"), "quick": ctx.start_timer(1)})

        if form == "beside a scope":  # An update cancels it while the local activity waits for its next attempt.
            yield from ctx.cancellation_scope(body)
        else:
            yield ctx.start_timer(1)
        local = ctx.local_activity("tests.python-asked", [], cancellation_policy="try_cancel", retry_policy={
            "max_attempts": 2, "backoff_seconds": [3]})
        ended = yield [local, ctx.start_timer(1)] if form == "group" else local
        yield ctx.wait_condition(lambda: len(self.asked) == 2, key="both")
        return [ended[0] if form == "group" else ended, self.asked]

    @workflow.update("ask")
    def ask(self, text: str) -> str:
        if text == "fail":
            raise RuntimeError("no")
        self.asked.append(text)
        if text == "stop":
            self.ctx.request_scope_cancellation(self.scope_id, "stop")
        return f"{text}?"


@pytest.mark.parametrize("form", ["alone", "group", "beside a scope"])
async def test_updates_are_answered_before_the_next_attempt(server_url: str, server_token: str, form: str) -> None:
    queue = f"py-asked-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        handle = await client.start_workflow(
            workflow_type="tests.python-asked", workflow_id=queue, task_queue=queue, input=[form])
        worker = Worker(client, task_queue=queue, workflows=[Asked], activities=[slow], poll_timeout=1)
        running = asyncio.create_task(worker.run())
        try:
            for _ in range(150):
                if "ActivityStarted" in [event["event_type"] async for event in handle.iter_history()]:
                    break
                await asyncio.sleep(0.1)
            texts = ["first", "stop" if form == "beside a scope" else "second"]
            for text in ["fail", *texts]:
                await client.update_workflow(queue, "ask", args=[text], wait_for="accepted")
            assert await handle.result(timeout=60) == [2, texts]
        finally:
            await worker.stop()
            await asyncio.gather(running, return_exceptions=True)
        kinds = [event["event_type"] async for event in handle.iter_history()]
    starts = [index for index, kind in enumerate(kinds) if kind == "ActivityStarted"]
    assert len(starts) == 2
    assert kinds[starts[0]:starts[1]].count("UpdateCompleted") == 3, kinds
    requests = kinds[starts[0]:starts[1]].count("CancellationScopeRequested")
    assert requests == (form == "beside a scope"), kinds
