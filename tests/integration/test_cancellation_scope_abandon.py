"""Live scoped ``abandon`` activities against Native 3.67.0 and later (sdk-python#582).

Set ``DURABLE_WORKFLOW_SERVER_URL`` to a Server whose ``cancellation_scopes``
capability lists ``abandon`` in ``activity_cancellation_policies``. Set
``DURABLE_WORKFLOW_SCOPE_HISTORY_DIR`` to keep each finished run's history
for the replay corpus.
"""

from __future__ import annotations

import asyncio
import tempfile
import uuid
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, Client, Replayer, Worker, activity, workflow
from tests.integration.test_cancellation_scopes import history_of, keep

ABANDON = "tests.python-scope-abandon"
WORK = "tests.python-scope-abandon-work"

def released(key: str) -> Path:
    """The file that lets the activity finish. The cooperative worker runs activities in their own process."""
    return Path(tempfile.gettempdir(), f"{key}.released")


@activity.defn(name=WORK)
async def abandoned_work(key: str) -> str:
    while not released(key).exists():
        await asyncio.sleep(0.1)
    return f"work {key} finished"


@workflow.defn(name=ABANDON)
class ScopeAbandonWorkflow:
    """Each case cancels a scope that left its ``abandon`` activity running."""

    def __init__(self) -> None:
        self.ctx: workflow.WorkflowContext | None = None
        self.done = False

    @workflow.signal("done")
    def mark_done(self) -> None:
        self.done = True

    @workflow.update("stop")
    def stop(self, reason: str) -> str | None:
        assert self.ctx is not None
        scope_id = self.ctx.cancellation_scope_id()
        if scope_id is not None:
            self.ctx.request_scope_cancellation(scope_id, reason, cleanup_timeout_seconds=30)
        return scope_id

    def run(self, ctx: workflow.WorkflowContext, case: str, key: str):  # type: ignore[no-untyped-def]
        self.ctx = ctx
        outcome: dict[str, Any] = {"case": case}
        handles: dict[str, Any] = {}

        def body(scope: workflow.CancellationScope):  # type: ignore[no-untyped-def]
            outcome["scope_id"] = scope.scope_id
            work = ctx.schedule_activity(
                WORK, [key], schedule_to_close_timeout=300, cancellation_policy="abandon",
            )
            if case == "direct":
                # An update cancels the scope while the run waits on the
                # activity, so Native delivers at the activity itself.
                try:
                    outcome["work"] = yield work
                except CancellationScopeCancelled as error:
                    outcome["cancelled"] = error.scope_id
                    return "cancelled at activity"
                return "activity finished"
            first = yield ctx.select({"delay": ctx.start_timer(1), "work": work})
            outcome["winner"] = first.key
            handles["work"] = first.handles["work"]
            yield scope.cancel("the deadline passed")
            if case == "finished":
                # Delivered at this timer, after the activity finished: its
                # handle keeps the result recorded before the delivery.
                try:
                    yield ctx.start_timer(3600)
                except CancellationScopeCancelled as error:
                    outcome["cancelled"] = error.scope_id
                outcome["work"] = yield first.handles["work"]
                return "kept the result"
            # handle: delivered at the handle while the activity still runs.
            try:
                outcome["work"] = yield first.handles["work"]
            except CancellationScopeCancelled as error:
                outcome["cancelled"] = error.scope_id
                return "cancelled at handle"
            return "handle resolved"

        outcome["scope"] = yield from ctx.cancellation_scope(body)
        # The test signals once the abandoned activity has finished.
        yield ctx.wait_condition(lambda: self.done, key="done")
        if case == "handle":
            # The result recorded after the delivery does not change the await.
            try:
                outcome["again"] = yield handles["work"]
            except CancellationScopeCancelled as error:
                outcome["again"] = f"cancelled in {error.scope_id}"
        return outcome


class HoldingWorker(Worker):
    """Keeps each claim's history, and can hold the claim that follows the scope's request."""

    histories: dict[str, list[dict[str, Any]]]
    holds: dict[str, tuple[asyncio.Event, asyncio.Event]]

    async def _replay_workflow_claim(self, cls: type, task: dict[str, Any], *args: Any, **kwargs: Any) -> Any:
        workflow_id = str(task.get("workflow_id"))
        kinds = {event.get("event_type") for event in task.get("history_events") or []}
        hold = self.holds.get(workflow_id)
        if hold is not None and "ScopeCancellationRequested" in kinds and "CancellationScopeDelivered" not in kinds:
            held, release = hold
            held.set()
            await release.wait()
            self.holds.pop(workflow_id, None)
        outcome, history = await super()._replay_workflow_claim(cls, task, *args, **kwargs)
        self.histories[workflow_id] = deepcopy(history)
        return outcome, history


def abandon_worker(client: Client, queue: str) -> HoldingWorker:
    worker = HoldingWorker(
        client, task_queue=queue, worker_id=queue + "-worker", workflows=[ScopeAbandonWorkflow],
        activities=[abandoned_work], capabilities=["cooperative_cancellation"],
    )
    worker.histories = {}
    worker.holds = {}
    return worker


async def lists_abandon(client: Client) -> bool:
    info = await client.get_cluster_info()
    block = info["worker_protocol"]["server_capabilities"].get("cancellation_scopes")
    return isinstance(block, dict) and "abandon" in (block.get("activity_cancellation_policies") or [])


async def until(handle: Any, kind: str, timeout: float = 60) -> list[dict[str, Any]]:
    for _ in range(int(timeout / 0.25)):
        history = await history_of(handle)
        if any(event["event_type"] == kind for event in history):
            return history
        await asyncio.sleep(0.25)
    raise AssertionError(f"no {kind} within {timeout}s")


def kinds_of(history: list[dict[str, Any]]) -> list[str]:
    return [event["event_type"] for event in history]


def payloads(history: list[dict[str, Any]], kind: str) -> list[dict[str, Any]]:
    return [event["payload"] for event in history if event["event_type"] == kind]


@pytest.fixture
def protocol(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")


async def run_case(server_url: str, server_token: str, case: str) -> tuple[Any, list[dict[str, Any]],
                                                                           HoldingWorker, Any, str]:
    queue = f"py-scope-abandon-{case}-{uuid.uuid4().hex[:8]}"
    key = queue
    async with Client(server_url, token=server_token, namespace="default") as client:
        if not await lists_abandon(client):
            pytest.skip("Server does not list abandon for scoped activities")
        worker = abandon_worker(client, queue)
        held, release = asyncio.Event(), asyncio.Event()
        if case == "finished":
            worker.holds[queue] = (held, release)
        running = asyncio.create_task(worker.run())
        try:
            for _ in range(200):
                if worker._registered:
                    break
                await asyncio.sleep(0.05)
            handle = await client.start_workflow(
                workflow_type=ABANDON, workflow_id=queue, task_queue=queue, input=[case, key],
            )
            if case == "direct":
                await until(handle, "ActivityStarted")
                await handle.update("stop", ["stop waiting"], wait_for="completed", wait_timeout_seconds=30)
            if case == "finished":
                # The activity finishes after the request and before the
                # claim that delivers it.
                await asyncio.wait_for(held.wait(), timeout=60)
                released(key).touch()
                await until(handle, "ActivityCompleted")
                release.set()
                await until(handle, "CancellationScopeDelivered")
            else:
                # The activity is still running when the scope is delivered.
                await until(handle, "CancellationScopeDelivered")
                assert "ActivityCompleted" not in kinds_of(await history_of(handle))
                released(key).touch()
                await until(handle, "ActivityCompleted")
            await handle.signal("done")
            result = await handle.result(timeout=120)
            history = await history_of(handle)
        finally:
            released(key).touch()
            await worker.stop()
            released(key).unlink(missing_ok=True)
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    return handle, history, worker, result, key


def assert_abandoned(history: list[dict[str, Any]], scope_id: str) -> None:
    """Delivery left the scoped abandon activity running, and its result was recorded as usual."""
    kinds = kinds_of(history)
    (scheduled,) = payloads(history, "ActivityScheduled")
    assert scheduled["activity"]["cancellation_policy"] == "abandon"
    assert scheduled["activity"]["cancellation_scope_id"] == scope_id
    (prepared,) = payloads(history, "CancellationScopeDeliveryPrepared")
    assert [member["activity_execution_id"] for member in prepared["activity_members"]] == [
        scheduled["activity_execution_id"],
    ]
    assert "ActivityCancelled" not in kinds
    assert len(payloads(history, "ActivityCompleted")) == 1


def replay_claim(worker: HoldingWorker, handle: Any, case: str, key: str) -> Any:
    claimed = worker.histories[handle.workflow_id]
    return Replayer(workflows=[ScopeAbandonWorkflow]).replay(
        deepcopy(claimed), [case, key], workflow_id=handle.workflow_id, run_id=handle.run_id,
        payload_codec="avro", cancellation_scopes=True,
    )


def finish(worker: HoldingWorker, handle: Any, case: str, key: str, history: list[dict[str, Any]],
           result: Any) -> None:
    replayed = replay_claim(worker, handle, case, key)
    assert [type(command).__name__ for command in replayed.commands] == ["CompleteWorkflow"]
    assert replayed.commands[0].result == result
    keep(f"scope-abandon-{case}", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=[case, key], public_history=history, result=result)


@pytest.mark.parametrize("case", ["handle", "direct"])
async def test_an_abandoned_scoped_activity_that_finishes_after_the_delivery_raises_the_cancellation(
    server_url: str, server_token: str, protocol: None, case: str,
) -> None:
    handle, history, worker, result, key = await run_case(server_url, server_token, case)
    scope_id = result["scope_id"]
    assert result["cancelled"] == scope_id
    assert "work" not in result
    assert_abandoned(history, scope_id)
    kinds = kinds_of(history)
    assert kinds.index("CancellationScopeDelivered") < kinds.index("ActivityCompleted")
    (delivered,) = payloads(history, "CancellationScopeDelivered")
    if case == "handle":
        assert result["scope"] == "cancelled at handle"
        assert result["again"] == f"cancelled in {scope_id}"
        assert delivered["call_kind"] == "selection_handle"
    else:
        assert result["scope"] == "cancelled at activity"
        assert delivered["call_kind"] == "activity"
    finish(worker, handle, case, key, history, result)


async def test_an_abandoned_scoped_activity_that_finishes_before_the_delivery_keeps_its_result(
    server_url: str, server_token: str, protocol: None,
) -> None:
    handle, history, worker, result, key = await run_case(server_url, server_token, "finished")
    scope_id = result["scope_id"]
    assert result["scope"] == "kept the result"
    assert result["cancelled"] == scope_id
    assert result["work"] == f"work {key} finished"
    assert_abandoned(history, scope_id)
    kinds = kinds_of(history)
    assert (kinds.index("ScopeCancellationRequested") < kinds.index("ActivityCompleted")
            < kinds.index("CancellationScopeDelivered"))
    (delivered,) = payloads(history, "CancellationScopeDelivered")
    assert delivered["call_kind"] == "timer"
    finish(worker, handle, "finished", key, history, result)
