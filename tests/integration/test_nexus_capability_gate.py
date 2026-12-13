"""A Nexus call ends once on a Server that does not run it (sdk-python#517).

Native Server releases through 3.56.0 do not list ``start_service_operation``
in ``supported_workflow_task_commands`` and refused each completion that
carried it, so the task was retried forever (server#1746). These scenarios
need such a Server and skip on one that runs the command.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, ServiceOperationsUnavailable, Worker, workflow
from durable_workflow.errors import WorkflowFailed
from durable_workflow.workflow import WorkflowContext
from tests.worker_observation import stop_and_drain

MESSAGE = "service_operations_unavailable: the connected runtime did not advertise start_service_operation support."


@workflow.defn(name="tests.nexus-gate.caller")
class NexusCaller:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        result = yield ctx.call_nexus_service("billing", "invoices", "create", ["ada"])
        return result.result


@workflow.defn(name="tests.nexus-gate.fallback")
class NexusFallback:
    def run(self, ctx: WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield ctx.call_nexus_service("billing", "invoices", "create", ["ada"])
        except ServiceOperationsUnavailable as error:
            yield ctx.start_timer(1)
            return error.reason
        return "called"


async def _runs_service_operations(client: Client) -> bool:
    info = await client.get_cluster_info()
    protocol = info.get("worker_protocol") if isinstance(info, dict) else None
    capabilities = protocol.get("server_capabilities") if isinstance(protocol, dict) else None
    commands = capabilities.get("supported_workflow_task_commands") if isinstance(capabilities, dict) else None
    return isinstance(commands, list) and "start_service_operation" in commands


async def _events(client: Client, workflow_id: str, run_id: str) -> list[dict[str, Any]]:
    return [event async for event in client.iter_history(workflow_id, run_id)]


def _types(events: list[dict[str, Any]]) -> list[str]:
    return [str(event.get("event_type")) for event in events]


@pytest.mark.asyncio
async def test_uncaught_refusal_fails_the_run_once(server_url: str, server_token: str) -> None:
    queue = f"nexus-gate-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if await _runs_service_operations(client):
            pytest.skip("Server runs start_service_operation")
        handle = await client.start_workflow(
            workflow_type="tests.nexus-gate.caller", task_queue=queue,
            workflow_id=f"{queue}-caller", input=[],
        )
        assert handle.run_id is not None
        worker = Worker(client, task_queue=queue, workflows=[NexusCaller, NexusFallback],
                        worker_id=f"{queue}-worker", poll_timeout=1.0, shutdown_timeout=5.0)
        runner = asyncio.create_task(worker.run())
        try:
            with pytest.raises(WorkflowFailed) as failure:
                await handle.result(timeout=30.0, poll_interval=0.1)
        finally:
            await stop_and_drain([worker], [runner])

        assert MESSAGE in str(failure.value)
        events = await _events(client, handle.workflow_id, handle.run_id)
        types = _types(events)
        assert types.count("WorkflowFailed") == 1
        assert not any(kind.startswith(("ServiceCall", "ServiceOperation")) for kind in types)
        failed = next(event for event in events if event.get("event_type") == "WorkflowFailed")
        payload = failed.get("payload") or {}
        assert "ServiceOperationsUnavailable" in str(payload)
        # One workflow task: no refused completion, no task failure, no retry.
        assert "WorkflowTaskFailed" not in types


@pytest.mark.asyncio
async def test_caught_refusal_continues_and_replays(server_url: str, server_token: str) -> None:
    queue = f"nexus-gate-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if await _runs_service_operations(client):
            pytest.skip("Server runs start_service_operation")
        handle = await client.start_workflow(
            workflow_type="tests.nexus-gate.fallback", task_queue=queue,
            workflow_id=f"{queue}-fallback", input=[],
        )
        assert handle.run_id is not None
        worker = Worker(client, task_queue=queue, workflows=[NexusCaller, NexusFallback],
                        worker_id=f"{queue}-worker", poll_timeout=1.0, shutdown_timeout=5.0)
        runner = asyncio.create_task(worker.run())
        try:
            # The timer turn replays the refusal and its fallback cold.
            assert await handle.result(timeout=30.0, poll_interval=0.1) == "service_operations_unavailable"
        finally:
            await stop_and_drain([worker], [runner])

        types = _types(await _events(client, handle.workflow_id, handle.run_id))
        assert "TimerFired" in types
        assert "WorkflowTaskFailed" not in types
        assert not any(kind.startswith(("ServiceCall", "ServiceOperation")) for kind in types)
