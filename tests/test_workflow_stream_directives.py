from __future__ import annotations

from typing import Any

from durable_workflow import serializer
from durable_workflow import workflow as workflow_module
from durable_workflow.worker import Worker
from durable_workflow.workflow import WorkflowContext, WorkflowStreamAppendItem
from tests.test_cooperative_cancellation_worker import ClaimServer, claimed_task


class StreamEmitter:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.append_workflow_stream("output", [WorkflowStreamAppendItem(payload={"step": 1})])
        yield ctx.close_workflow_stream("output")
        return "done"


async def run_emitter() -> tuple[ClaimServer, list[dict[str, Any]] | None]:
    cls = workflow_module.defn(name="stream-emitter")(StreamEmitter)
    server = ClaimServer(history=[])
    worker = Worker(server.client, task_queue="queue", worker_id="cooperative-worker", workflows=[cls])
    await worker._register()
    result = await worker._run_workflow_task({
        **claimed_task(observed=False), "workflow_type": "stream-emitter", "arguments": serializer.envelope([]),
    })
    return server, result


async def test_stream_emit_sends_directives() -> None:
    server, result = await run_emitter()
    server.client.fail_workflow_task.assert_not_awaited()
    assert result is not None
    streams = [command["workflow_stream"] for command in result if "workflow_stream" in command]
    assert [stream["operation"] for stream in streams] == ["append", "close"]
    assert all(command["type"] == "record_side_effect" for command in result if "workflow_stream" in command)


