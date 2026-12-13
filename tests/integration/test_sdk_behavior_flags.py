"""A turn-negotiating worker is an SDK behaviour flag reader (sdk-python#516).

Native release builds do not author flags yet (server#1784), so this checks
the ordinary state against a live Server: the worker offers the reader, the
Server acknowledges it, and every claim's empty ``effective_sdk_behavior_flags``
matches the history the worker validates. The flagged state was checked
against a Native 3.55.0 build that authors flags; its retained histories are
in ``tests/fixtures/replay_regressions/``.
"""

from __future__ import annotations

import asyncio
import uuid

import pytest

from durable_workflow import Client, Worker, workflow
from durable_workflow._behavior_flags import supports_reader
from durable_workflow._workflow_task_history import supports_staged_turns
from durable_workflow.workflow import WorkflowContext
from tests.worker_observation import stop_and_drain


@workflow.defn(name="tests.behavior-flags.live-timer")
class LiveFlagTimer:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        flagged = [ctx._behavior_flag("python.fixture-future-order")]
        yield ctx.start_timer(1)
        flagged.append(ctx._behavior_flag("python.fixture-future-order"))
        return flagged


@pytest.mark.asyncio
async def test_turn_worker_reads_an_unflagged_run(server_url: str, server_token: str) -> None:
    queue = f"behavior-flags-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        info = await client.get_cluster_info()
        protocol = info.get("worker_protocol") if isinstance(info, dict) else None
        capabilities = protocol.get("server_capabilities") if isinstance(protocol, dict) else None
        if not (supports_staged_turns(capabilities) and supports_reader(capabilities)):
            pytest.skip("Server does not advertise logical turns and the SDK behavior flag reader")
        handle = await client.start_workflow(
            workflow_type="tests.behavior-flags.live-timer", task_queue=queue,
            workflow_id=f"{queue}-run", input=[],
        )
        worker = Worker(client, task_queue=queue, workflows=[LiveFlagTimer], worker_id=f"{queue}-worker",
                        poll_timeout=1.0, shutdown_timeout=5.0, supported_patch_ids=[])
        runner = asyncio.create_task(worker.run())
        try:
            assert await handle.result(timeout=30.0, poll_interval=0.1) == [False, False]
            assert worker._flag_reader_registered is True
        finally:
            await stop_and_drain([worker], [runner])
