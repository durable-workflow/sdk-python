from __future__ import annotations

from typing import Any

import pytest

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


async def run_emitter(capabilities: dict[str, Any] | None) -> tuple[ClaimServer, list[dict[str, Any]] | None]:
    cls = workflow_module.defn(name="stream-emitter")(StreamEmitter)
    server = ClaimServer(history=[])
    info = server.client.get_cluster_info.return_value
    if capabilities is None:
        info.pop("capabilities", None)
    else:
        info["capabilities"] = capabilities
    worker = Worker(server.client, task_queue="queue", worker_id="cooperative-worker", workflows=[cls])
    await worker._register()
    result = await worker._run_workflow_task({
        **claimed_task(observed=False), "workflow_type": "stream-emitter", "arguments": serializer.envelope([]),
    })
    return server, result


# sdk-python#561: Native before 3.62.0 drops a record_side_effect's
# workflow_stream directive, so the worker fails the task instead of sending it.
@pytest.mark.parametrize("capabilities", [
    None, {}, {"workflow_streams": True}, {"workflow_stream_directives": False},
    {"workflow_stream_directives": "true"},
])
async def test_stream_emit_fails_the_task_without_the_directives_capability(
    capabilities: dict[str, Any] | None,
) -> None:
    server, result = await run_emitter(capabilities)
    assert result is None
    server.client.complete_workflow_task.assert_not_awaited()
    failure = server.client.fail_workflow_task.await_args.kwargs
    assert failure["failure_type"] == "RuntimeCapabilityUnsupported"
    assert failure["message"].startswith("workflow_stream_directives_unavailable:")
    assert "Native 3.62.0" in failure["message"]


async def test_stream_emit_sends_directives_when_the_server_applies_them() -> None:
    server, result = await run_emitter({"workflow_streams": True, "workflow_stream_directives": True})
    server.client.fail_workflow_task.assert_not_awaited()
    assert result is not None
    streams = [command["workflow_stream"] for command in result if "workflow_stream" in command]
    assert [stream["operation"] for stream in streams] == ["append", "close"]
    assert all(command["type"] == "record_side_effect" for command in result if "workflow_stream" in command)
