"""Starts that reserve timeout-cleanup time, through an installed Server (sdk-python#599).

Needs native Server 3.71.0 or later. Each start sets ``timeout_cleanup_seconds``:
with no worker that advertises timeout cleanup, Native refuses it and starts
nothing; with a cooperative worker, workflow code runs its cleanup before the
run closes as timed out.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import pytest

from durable_workflow import Client, TimeoutCleanupNotSupported, Worker, activity, workflow
from durable_workflow.errors import (
    ChildWorkflowFailed,
    WorkflowNotFound,
    WorkflowTimedOut,
    WorkflowTimeoutCleanupRequested,
)
from durable_workflow.workflow import WorkflowContext
from tests.worker_observation import stop_and_drain


@workflow.defn(name="tests.timeout-cleanup-start.wait")
class WaitThenCleanUp:
    @workflow.signal("wake")
    def wake(self) -> None:
        pass

    def run(self, ctx: WorkflowContext, label: str):  # type: ignore[no-untyped-def]
        try:
            yield ctx.start_timer(300)
        except WorkflowTimeoutCleanupRequested as error:
            assert error.context is not None and error.context.cause == "timeout"
            with ctx.cancellation_shield():
                yield ctx.schedule_activity("tests.timeout-cleanup-start.clean", [label],
                                            start_to_close_timeout=10)
            raise
        return "not timed out"


@workflow.defn(name="tests.timeout-cleanup-start.parent")
class ParentOfCleaningChild:
    def run(self, ctx: WorkflowContext, queue: str, child_id: str):  # type: ignore[no-untyped-def]
        try:
            yield ctx.start_child_workflow(
                "tests.timeout-cleanup-start.wait", ["child"], task_queue=queue, workflow_id=child_id,
                execution_timeout_seconds=16, timeout_cleanup_seconds=10,
            )
        except ChildWorkflowFailed:
            return "child timed out"
        return "child finished"


@activity.defn(name="tests.timeout-cleanup-start.clean")
async def clean(label: str) -> str:
    return f"cleaned {label}"


async def _raw(client: Client, workflow_id: str) -> dict[str, Any]:
    data = await client._request("GET", f"/workflows/{workflow_id}")
    assert isinstance(data, dict)
    return data


def _cleanup(raw: dict[str, Any]) -> dict[str, Any]:
    run = raw.get("run")
    cleanup = run.get("timeout_cleanup") if isinstance(run, dict) else None
    cleanup = cleanup if isinstance(cleanup, dict) else raw.get("timeout_cleanup")
    assert isinstance(cleanup, dict), raw
    return cleanup


async def _timed_out(client: Client, workflow_id: str) -> dict[str, Any]:
    for _ in range(300):
        raw = await _raw(client, workflow_id)
        status = str(raw.get("status") or "").lower()
        if status in {"timed_out", "failed", "completed", "cancelled", "terminated"}:
            # Native closes a timed-out run as failed with closed_reason timed_out.
            assert raw.get("closed_reason") == "timed_out", raw
            return raw
        await asyncio.sleep(0.2)
    raise AssertionError(f"{workflow_id} did not close")


async def test_natives_refusal_is_typed_and_starts_nothing(server_url: str, server_token: str) -> None:
    queue = f"cleanup-refused-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        with pytest.raises(TimeoutCleanupNotSupported) as raised:
            await client.start_workflow(
                workflow_type="tests.timeout-cleanup-start.wait", task_queue=queue, workflow_id=f"{queue}-root",
                input=["root"], execution_timeout_seconds=30, timeout_cleanup_seconds=5,
            )
        assert raised.value.task_queue == queue
        assert raised.value.status == 422
        with pytest.raises(TimeoutCleanupNotSupported):
            await client.signal_with_start(
                f"{queue}-intake", "wake", workflow_type="tests.timeout-cleanup-start.wait", task_queue=queue,
                input=["intake"], run_timeout_seconds=30, timeout_cleanup_seconds=5,
            )
        for workflow_id in (f"{queue}-root", f"{queue}-intake"):
            with pytest.raises(WorkflowNotFound):
                await client.describe_workflow(workflow_id)


async def test_root_signal_with_start_and_child_runs_clean_up_before_timing_out(
    server_url: str, server_token: str,
) -> None:
    queue = f"cleanup-runs-{uuid.uuid4().hex[:10]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        worker = Worker(
            client, task_queue=queue, worker_id=f"{queue}-worker",
            workflows=[WaitThenCleanUp, ParentOfCleaningChild], activities=[clean],
            capabilities=["cooperative_cancellation"], poll_timeout=1.0, shutdown_timeout=5.0,
        )
        runner = asyncio.create_task(worker.run())
        try:
            await asyncio.sleep(1.5)  # the worker registers before the admission check
            root = await client.start_workflow(
                workflow_type="tests.timeout-cleanup-start.wait", task_queue=queue, workflow_id=f"{queue}-root",
                input=["root"], execution_timeout_seconds=18, run_timeout_seconds=16, timeout_cleanup_seconds=11,
            )
            await client.signal_with_start(
                f"{queue}-intake", "wake", workflow_type="tests.timeout-cleanup-start.wait", task_queue=queue,
                input=["intake"], execution_timeout_seconds=16, timeout_cleanup_seconds=10,
            )
            child_id = f"{queue}-child"
            parent = await client.start_workflow(
                workflow_type="tests.timeout-cleanup-start.parent", task_queue=queue,
                workflow_id=f"{queue}-parent", input=[queue, child_id],
            )

            with pytest.raises(WorkflowTimedOut):
                await root.result(timeout=60.0, poll_interval=0.2)
            assert await parent.result(timeout=60.0, poll_interval=0.2) == "child timed out"
            for workflow_id, allowance in ((f"{queue}-root", 11), (f"{queue}-intake", 10), (child_id, 10)):
                raw = await _timed_out(client, workflow_id)
                cleanup = _cleanup(raw)
                assert cleanup.get("outcome") == "completed", (workflow_id, cleanup)
                assert cleanup.get("allowance_seconds") == allowance, cleanup
                assert cleanup.get("cause") == "timeout", cleanup
                events = [event async for event in client.iter_history(workflow_id, raw["run_id"])]
                types = [event.get("event_type") for event in events]
                # The shielded cleanup activity ran inside the allowance.
                assert "WorkflowTimeoutCleanupStarted" in types and "ActivityCompleted" in types, types
                assert types.index("WorkflowTimeoutCleanupStarted") < types.index("ActivityCompleted")
                assert types[-1] == "WorkflowTimedOut", types
                print(f"{workflow_id}: cleanup started {cleanup.get('started_at')}, closed {raw.get('closed_at')}")
        finally:
            await stop_and_drain([worker], [runner])
