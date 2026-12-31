"""Values with up to 1,024 nested lists and maps go through every call; one level more is refused (sdk-python#823)."""

from __future__ import annotations

import asyncio
import logging
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from durable_workflow import Client, Worker, activity, workflow
from durable_workflow.errors import ActivityFailed
from tests.test_deepest_values import LEVELS, depth, nested

# The arguments of a call are a list around the value.
ARGUMENT = LEVELS - 1
# The client reads the Server's JSON with Python's own reader.
needs_deep_json = pytest.mark.skipif(sys.version_info < (3, 12), reason="json.loads stops at about 990 levels")
levels: dict[str, int] = {}
attempts: dict[str, int] = {}


@activity.defn(name="tests.deepest.echo")
def echo(value: Any) -> Any:
    return value


@activity.defn(name="tests.deepest.make")
def make(run: str, count: int) -> Any:
    attempts[run] = attempts.get(run, 0) + 1
    return nested(count)


@workflow.defn(name="tests.deepest.everything")
class Everything:
    def __init__(self) -> None:
        self.noted: Any = None
        self.added: Any = None

    @workflow.signal("note")
    def note(self, value: Any) -> None:
        self.noted = value

    @workflow.update("add")
    def add(self, value: Any) -> Any:
        self.added = value
        return value

    @workflow.query("read")
    def read(self, count: int) -> Any:
        return nested(count)

    def run(self, ctx: workflow.WorkflowContext, given: Any) -> workflow.WorkflowGenerator:
        echoed = yield ctx.schedule_activity("tests.deepest.echo", [given])
        locally = yield ctx.local_activity("tests.deepest.echo", [given])
        made = yield ctx.side_effect(lambda: nested(LEVELS))
        yield ctx.wait_condition(lambda: self.noted is not None and self.added is not None)
        assert [depth(value) for value in (given, echoed, locally, self.noted, self.added)] == [ARGUMENT] * 5
        return made


@workflow.defn(name="tests.deepest.one-more")
class OneMore:
    def run(self, ctx: workflow.WorkflowContext, run: str, at: str) -> workflow.WorkflowGenerator:
        if at == "activity result":
            try:
                yield ctx.schedule_activity("tests.deepest.make", [run, LEVELS + 1])
            except ActivityFailed as error:
                return str(error)
        if at == "argument":
            yield ctx.schedule_activity("tests.deepest.echo", [nested(levels[run] - 1)])
        if at == "side effect":
            yield ctx.side_effect(lambda: nested(levels[run]))
        return nested(levels[run]) if at == "result" else "done"


@asynccontextmanager
async def running(server_url: str, token: str) -> AsyncIterator[tuple[Client, str]]:
    queue = f"py-deepest-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=token, namespace="default") as client:
        worker = Worker(client, task_queue=queue, workflows=[Everything, OneMore], activities=[echo, make],
                        poll_timeout=2)
        task = asyncio.create_task(worker.run())
        try:
            yield client, queue
        finally:
            await worker.stop()
            await asyncio.gather(task, return_exceptions=True)


@needs_deep_json
@pytest.mark.parametrize("kind", ["maps", "lists"])
async def test_the_deepest_value_goes_through_every_call(server_url: str, server_token: str, kind: str) -> None:
    async with running(server_url, server_token) as (client, queue):
        handle = await client.start_workflow(workflow_type="tests.deepest.everything", workflow_id=queue,
                                             task_queue=queue, input=[nested(ARGUMENT, kind)])
        assert depth((await handle.query("read", [LEVELS]))["result"]) == LEVELS  # The worker now has the run.
        await handle.signal("note", [nested(ARGUMENT, kind)])
        assert depth((await handle.update("add", [nested(ARGUMENT, kind)], wait_for="completed"))["result"]) == ARGUMENT
        assert depth(await handle.result(timeout=20)) == LEVELS
        assert (await client.describe_workflow(queue)).status == "completed"
        assert [event async for event in handle.iter_history()]


async def test_the_client_refuses_one_level_more(server_url: str, server_token: str) -> None:
    async with running(server_url, server_token) as (client, queue):
        start = {"workflow_type": "tests.deepest.everything", "workflow_id": queue, "task_queue": queue}
        with pytest.raises((ValueError, RecursionError), match="1024"):
            await client.start_workflow(**start, input=[nested(LEVELS)])
        handle = await client.start_workflow(**start, input=[nested(1)])
        for call in (handle.signal, handle.update, handle.query):
            with pytest.raises((ValueError, RecursionError), match="1024"):
                await call("note", [nested(LEVELS)])


async def test_an_activity_whose_result_has_one_level_more_fails_for_good(server_url: str, server_token: str) -> None:
    async with running(server_url, server_token) as (client, queue):
        handle = await client.start_workflow(workflow_type="tests.deepest.one-more", workflow_id=queue,
                                             task_queue=queue, input=[queue, "activity result"])
        failure = await handle.result(timeout=20)
        assert "nested too deeply" in failure or "nesting exceeds" in failure
        assert attempts[queue] == 1


@pytest.mark.parametrize("at", ["argument", "side effect", pytest.param("result", marks=needs_deep_json)])
async def test_a_run_goes_on_once_its_code_is_corrected(
    server_url: str, server_token: str, at: str, caplog: pytest.LogCaptureFixture,
) -> None:
    async with running(server_url, server_token) as (client, queue):
        levels[queue] = LEVELS + 1
        with caplog.at_level(logging.WARNING, "durable_workflow"):
            handle = await client.start_workflow(workflow_type="tests.deepest.one-more", workflow_id=queue,
                                                 task_queue=queue, input=[queue, at])
            await asyncio.sleep(3)
        assert "nested too deeply" in caplog.text or "nesting exceeds" in caplog.text
        assert (await client.describe_workflow(queue)).status not in ("completed", "failed")
        levels[queue] = LEVELS
        result = await handle.result(timeout=30)
        assert depth(result) == LEVELS if at == "result" else result == "done"
