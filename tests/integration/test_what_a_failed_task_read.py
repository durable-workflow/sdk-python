"""What a failed task answered and read behind its last local activity doesn't count (durable-workflow/.github#1052)."""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow

runs: dict[str, list[str]] = {}


@activity.defn(name="step")
def step(run: str, name: str) -> str:
    runs.setdefault(run, []).append(name)
    return name


@workflow.defn(name="reads-then-fails")
class ReadsThenFails:
    corrected = False

    def __init__(self) -> None:
        self.asked = 0

    @workflow.update("ask")
    def ask(self, value: int) -> int:
        self.asked += 1
        return value

    def run(self, ctx: workflow.WorkflowContext, run: str, form: str, number: int) -> Any:
        inbox, read = ctx.message_stream("inbox"), []
        if number == 2:
            return [message.arguments[0] for message in (yield from inbox.receive())]
        yield ctx.start_timer(3)
        if form != "update":
            read += [message.arguments[0] for message in (yield from inbox.receive())]
        yield ctx.local_activity("step", [run, "charge"])
        if form == "messages, then a new run" and self.corrected:
            return ctx.continue_as_new(run, form, 2)
        if form != "update":
            read += [message.arguments[0] for message in (yield from inbox.receive())]
        if not self.corrected:
            ctx.schedule_activity("step", [run, "never yielded"])
            yield object()
        if self.asked:
            read.append((yield ctx.schedule_activity("step", [run, "ship"])))
        return read


@pytest.mark.parametrize(("form", "result", "steps"), [
    ("update", ["ship"], ["charge", "ship"]),
    ("messages", ["one", "two"], ["charge"]),
    ("messages, then a new run", ["two"], ["charge"]),
])
async def test_it_is_answered_and_read_by_the_corrected_workflow(
    server_url: str, server_token: str, monkeypatch: pytest.MonkeyPatch, form: str, result: list[str], steps: list[str],
) -> None:
    queue = f"py-read-{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(ReadsThenFails, "corrected", False)
    async with Client(server_url, token=server_token, namespace="default") as client:

        async def serve(seconds: float) -> None:
            worker = Worker(client, task_queue=queue, workflows=[ReadsThenFails], activities=[step], poll_timeout=1)
            task = asyncio.create_task(worker.run())
            await asyncio.sleep(seconds)
            await worker.stop()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        await serve(1)
        run = await client.start_workflow(
            workflow_type="reads-then-fails", workflow_id=queue, task_queue=queue, input=[queue, form, 1],
        )
        await serve(1)
        # All of it comes with the task that the timer begins.
        if form == "update":
            await client.update_workflow(queue, "ask", args=[5], wait_for="accepted")
        else:
            for text in ("one", "two"):
                await client.append_message_stream(queue, "inbox", text, args=[text])
        await asyncio.sleep(3)
        await serve(4)
        monkeypatch.setattr(ReadsThenFails, "corrected", True)
        await serve(6)
        kinds = [event["event_type"] for event in (await client.get_history(queue, run.run_id))["events"]]
        last = await client.describe_workflow(queue)
        assert (last.status, runs[queue], kinds.count("UpdateCompleted")) == (
            "completed", steps, int(form == "update")), kinds
        assert await client.get_workflow_handle(queue).result(timeout=5) == result, kinds
