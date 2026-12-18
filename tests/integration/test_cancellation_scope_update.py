"""Live update handlers that cancel a cancellation scope (sdk-python#548).

Set ``DURABLE_WORKFLOW_SERVER_URL`` to a Server that advertises
``cancellation_scopes`` version 1 (Native 3.58.0 and later). Set
``DURABLE_WORKFLOW_SCOPE_HISTORY_DIR`` to keep each finished run's history
for the replay corpus.
"""

from __future__ import annotations

import asyncio
import uuid
from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, Client, Replayer, workflow
from durable_workflow.cancellation import ScopedCancellationContext
from durable_workflow.errors import UpdateFailed
from tests.integration.test_cancellation_scopes import (
    AFTER,
    RecordingWorker,
    advertised,
    after_activity,
    history_of,
    keep,
)

UPDATE = "tests.python-scope-update"


@workflow.defn(name=UPDATE)
class ScopeUpdateWorkflow:
    """A scope waits on a long timer until an update cancels it."""

    def __init__(self) -> None:
        self.ctx: workflow.WorkflowContext | None = None

    @workflow.update("stop")
    def stop(self, reason: str) -> str | None:
        assert self.ctx is not None
        scope_id = self.ctx.cancellation_scope_id()
        if scope_id is not None:
            self.ctx.request_scope_cancellation(scope_id, reason, cleanup_timeout_seconds=30)
        return scope_id

    @workflow.update("stop_then_fail")
    def stop_then_fail(self) -> None:
        assert self.ctx is not None
        scope_id = self.ctx.cancellation_scope_id()
        assert scope_id is not None
        self.ctx.request_scope_cancellation(scope_id, "never sent")
        raise RuntimeError("the update failed after its request")

    @workflow.query("waiting_scope")
    def waiting_scope(self) -> str | None:
        assert self.ctx is not None
        return self.ctx.cancellation_scope_id()

    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        outcome: dict[str, Any] = {}

        def body(scope: workflow.CancellationScope):  # type: ignore[no-untyped-def]
            outcome["scope_id"] = scope.scope_id
            try:
                yield ctx.start_timer(3600)
            except CancellationScopeCancelled as error:
                assert isinstance(error.context, ScopedCancellationContext)
                outcome["cancelled"] = error.scope_id
                outcome["reason"] = error.context.root_context.reason
                return "cancelled by update"
            return "timer fired"

        outcome["scope"] = yield from ctx.cancellation_scope(body)
        outcome["after"] = yield ctx.schedule_activity(AFTER, [outcome["scope"]], start_to_close_timeout=60)
        return outcome


def update_worker(client: Client, queue: str) -> RecordingWorker:
    worker = RecordingWorker(
        client, task_queue=queue, worker_id=queue + "-worker", workflows=[ScopeUpdateWorkflow],
        activities=[after_activity], capabilities=["cooperative_cancellation"],
    )
    worker.histories = {}
    return worker


def kinds_of(history: list[dict[str, Any]]) -> list[str]:
    return [event["event_type"] for event in history]


@pytest.fixture
def protocol(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")


async def until_waiting(handle: Any) -> None:
    for _ in range(120):
        if "TimerScheduled" in kinds_of(await history_of(handle)):
            return
        await asyncio.sleep(0.25)
    raise AssertionError("the scope never started its timer")


async def run_case(
    server_url: str, server_token: str, case: str,
) -> tuple[Any, list[dict[str, Any]], RecordingWorker, dict[str, Any]]:
    queue = f"py-scope-update-{case}-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if not await advertised(client):
            pytest.skip("Server does not advertise cancellation_scopes version 1")
        worker = update_worker(client, queue)
        running = asyncio.create_task(worker.run())
        evidence: dict[str, Any] = {}
        try:
            handle = await client.start_workflow(workflow_type=UPDATE, workflow_id=queue, task_queue=queue, input=[])
            await until_waiting(handle)
            evidence["waiting_scope"] = (await handle.query("waiting_scope"))["result"]
            if case == "failed":
                with pytest.raises(UpdateFailed) as failed:
                    await handle.update("stop_then_fail", wait_for="completed", wait_timeout_seconds=30)
                evidence["failure"] = str(failed.value)
                evidence["after_failure"] = await history_of(handle)
                evidence["still_waiting"] = (await handle.query("waiting_scope"))["result"]
            receipt = await handle.update(
                "stop", ["the customer cancelled"], wait_for="completed", wait_timeout_seconds=30,
            )
            evidence["receipt"] = receipt
            result = await handle.result(timeout=120)
            history = await history_of(handle)
        finally:
            await worker.stop()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    evidence["result"] = result
    return handle, history, worker, evidence


def assert_update_cancelled_scope(
    history: list[dict[str, Any]], claimed: list[dict[str, Any]], result: dict[str, Any], receipt: Any,
) -> None:
    """``history`` is the public history; ``claimed`` the worker's, which keeps each event's task."""
    scope_id = result["scope_id"]
    assert receipt["update_status"] == "completed"
    assert receipt["result"] == scope_id
    assert result["scope"] == "cancelled by update"
    assert result["cancelled"] == scope_id
    assert result["reason"] == "the customer cancelled"
    assert result["after"] == "after scope: cancelled by update"
    assert kinds_of(history)[-1] == "WorkflowCompleted"
    kinds = kinds_of(claimed)
    requested = [event for event in claimed if event["event_type"] == "ScopeCancellationRequested"]
    assert len(requested) == 1
    request = requested[0]
    assert request["payload"]["scope_id"] == scope_id
    assert request["payload"]["reason"] == "the customer cancelled"
    assert request["payload"]["cleanup_timeout_seconds"] == 30
    # The request rides in the update's completion, ahead of its outcome.
    completed = [event for event in claimed if event["event_type"] == "UpdateCompleted"
                 and event["payload"].get("update_name") == "stop"]
    assert len(completed) == 1 and completed[0]["workflow_task_id"] == request["workflow_task_id"]
    assert claimed.index(request) < claimed.index(completed[0])
    # Delivery happens on a later task: the timer is fenced and the run
    # continues after the scope.
    delivered = next(event for event in claimed if event["event_type"] == "CancellationScopeDelivered")
    assert delivered["workflow_task_id"] != request["workflow_task_id"]
    assert delivered["payload"]["sequence"] == 2
    assert "TimerCancelled" in kinds
    assert kinds.index("CancellationScopeDelivered") < kinds.index("ActivityScheduled")


def replay_claim(worker: RecordingWorker, handle: Any) -> Any:
    return Replayer(workflows=[ScopeUpdateWorkflow]).replay(
        deepcopy(worker.histories[handle.workflow_id]), [], workflow_id=handle.workflow_id, run_id=handle.run_id,
        payload_codec="avro", cancellation_scopes=True,
    )


async def test_an_update_cancels_the_scope_the_workflow_waits_in(
    server_url: str, server_token: str, protocol: None,
) -> None:
    handle, history, worker, evidence = await run_case(server_url, server_token, "cancel")
    result = evidence["result"]
    assert evidence["waiting_scope"] == result["scope_id"]
    assert_update_cancelled_scope(history, worker.histories[handle.workflow_id], result, evidence["receipt"])
    replayed = replay_claim(worker, handle)
    assert [type(command).__name__ for command in replayed.commands] == ["CompleteWorkflow"]
    assert replayed.commands[0].result == result
    keep("scope-update-cancel", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=[], public_history=history, result=result)


async def test_a_failed_update_leaves_the_scope_running(
    server_url: str, server_token: str, protocol: None,
) -> None:
    handle, history, worker, evidence = await run_case(server_url, server_token, "failed")
    result = evidence["result"]
    assert "the update failed after its request" in evidence["failure"]
    # The failed update committed no request: the scope still holds its timer.
    after_failure = evidence["after_failure"]
    assert "UpdateCompleted" in kinds_of(after_failure)
    for kind in ("ScopeCancellationRequested", "CancellationScopeRequested", "TimerCancelled"):
        assert kind not in kinds_of(after_failure), kind
    assert evidence["still_waiting"] == result["scope_id"]
    # A later successful update still cancels it.
    assert_update_cancelled_scope(history, worker.histories[handle.workflow_id], result, evidence["receipt"])
    replayed = replay_claim(worker, handle)
    assert [type(command).__name__ for command in replayed.commands] == ["CompleteWorkflow"]
    assert replayed.commands[0].result == result
    keep("scope-update-failed", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=[], public_history=history, result=result)
