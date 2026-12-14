"""Live cancellation scopes against Native (sdk-python#545).

Set ``DURABLE_WORKFLOW_SERVER_URL``. A Server that advertises
``cancellation_scopes`` version 1 runs the scope tests. One that does not runs
the refusal test. Set ``DURABLE_WORKFLOW_SCOPE_HISTORY_DIR`` to keep each
finished run's history for the replay corpus.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from durable_workflow import (
    CancellationScopeCancelled,
    CancellationScopeNotSupported,
    Client,
    Replayer,
    Worker,
    activity,
    workflow,
)
from durable_workflow.cancellation import ScopedCancellationContext
from durable_workflow.errors import ActivityCancelled, WorkflowCancelled, WorkflowFailed

PARENT = "tests.python-scope-parent"
CHILD = "tests.python-scope-child"
REFUSED = "tests.python-scope-refused"
SLOW = "tests.python-scope-slow"
AFTER = "tests.python-scope-after"


@activity.defn(name=SLOW)
async def slow_activity() -> str:
    context = activity.context()
    for _ in range(600):
        await context.heartbeat()
        await asyncio.sleep(0.2)
    return "slow activity finished"


@activity.defn(name=AFTER)
async def after_activity(summary: str) -> str:
    return "after scope: " + summary


@workflow.defn(name=CHILD)
class ScopeChildWorkflow:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield ctx.start_timer(3600)
        except WorkflowCancelled:
            return "child cleaned up"
        return "child finished"


@workflow.defn(name=PARENT)
class ScopeParentWorkflow:
    def __init__(self) -> None:
        self.released = False

    @workflow.signal("release")
    def release(self) -> None:
        self.released = True

    def run(self, ctx: workflow.WorkflowContext, child_policy: str):  # type: ignore[no-untyped-def]
        outcome: dict[str, Any] = {}
        # Made before the scope opens, so it stays a root member. A scoped
        # child can wait beside it in a selection.
        released = ctx.wait_condition(lambda: self.released, key="release")

        def body(scope: workflow.CancellationScope):  # type: ignore[no-untyped-def]
            outcome["scope_id"] = scope.scope_id
            # Native selections have two members; each winner leaves its
            # scoped partner running.
            work = ctx.schedule_activity(
                SLOW, [], start_to_close_timeout=300, heartbeat_timeout=30, cancellation_policy="try_cancel",
            )
            first = yield ctx.select({"deadline": ctx.start_timer(1), "work": work})
            quick = ctx.schedule_activity(AFTER, ["quick"], start_to_close_timeout=60)
            second = yield ctx.select({"quick": quick, "timer": ctx.start_timer(3600)})
            child = ctx.start_child_workflow(CHILD, [], cancellation_policy=child_policy)
            third = yield ctx.select({"release": released, "child": child})
            outcome["winners"] = [first.key, second.key, third.key]
            yield scope.cancel("deadline passed", cleanup_timeout_seconds=120)
            try:
                yield ctx.start_timer(3600)
            except CancellationScopeCancelled as error:
                assert isinstance(error.context, ScopedCancellationContext)
                outcome["cancelled_scope"] = error.scope_id
                outcome["reason"] = error.context.root_context.reason
                return "scope cancelled"
            return "scope not cancelled"

        outcome["scope"] = yield from ctx.cancellation_scope(body)
        outcome["after"] = yield ctx.schedule_activity(AFTER, [outcome["scope"]], start_to_close_timeout=60)
        return outcome


@workflow.defn(name=REFUSED)
class ScopeRefusedWorkflow:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        try:
            yield from ctx.cancellation_scope(lambda: ctx.start_timer(1))
        except CancellationScopeNotSupported as error:
            return error.reason
        return "scope opened"


class RecordingWorker(Worker):
    """Keeps the full worker-format history each workflow claim replayed."""

    histories: dict[str, list[dict[str, Any]]]

    async def _replay_workflow_claim(self, cls: type, task: dict[str, Any], *args: Any, **kwargs: Any) -> Any:
        outcome, history = await super()._replay_workflow_claim(cls, task, *args, **kwargs)
        self.histories[str(task.get("workflow_id"))] = deepcopy(history)
        return outcome, history


def scope_worker(client: Client, queue: str) -> RecordingWorker:
    worker = RecordingWorker(
        client, task_queue=queue, worker_id=queue + "-worker",
        workflows=[ScopeParentWorkflow, ScopeChildWorkflow, ScopeRefusedWorkflow],
        activities=[slow_activity, after_activity], capabilities=["cooperative_cancellation"],
    )
    worker.histories = {}
    return worker


async def advertised(client: Client) -> bool:
    info = await client.get_cluster_info()
    capabilities = info["worker_protocol"]["server_capabilities"]
    block = capabilities.get("cancellation_scopes")
    return isinstance(block, dict) and block.get("supported") is True and block.get("version") == 1


async def history_of(handle: Any) -> list[dict[str, Any]]:
    history = await handle.get_history(page_size=1000)
    return history.get("events", history.get("history_events", []))


def keep(name: str, history: list[dict[str, Any]], **identity: Any) -> None:
    directory = os.environ.get("DURABLE_WORKFLOW_SCOPE_HISTORY_DIR")
    if directory:
        Path(directory, name + ".json").write_text(
            json.dumps({**identity, "history": history}, indent=1), encoding="utf-8",
        )


@pytest.fixture
def protocol(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DURABLE_WORKFLOW_WORKER_PROTOCOL_VERSION", "1.20")


@pytest.mark.parametrize("child_policy", ["try_cancel", "wait_cancellation_completed", "abandon"])
async def test_scope_with_activity_timer_and_child_is_cancelled_and_parent_continues(
    server_url: str, server_token: str, protocol: None, child_policy: str,
) -> None:
    queue = f"py-scope-{child_policy.replace('_', '-')}-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if not await advertised(client):
            pytest.skip("Server does not advertise cancellation_scopes version 1")
        worker = scope_worker(client, queue)
        running = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(
                workflow_type=PARENT, workflow_id=queue, task_queue=queue, input=[child_policy],
            )
            # Release the root condition once the scoped child runs.
            for _ in range(240):
                if any(event["event_type"] == "ChildRunStarted" for event in await history_of(handle)):
                    break
                await asyncio.sleep(0.5)
            await handle.signal("release")
            result = await handle.result(timeout=180)
            history = await history_of(handle)
        finally:
            await worker.stop()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    assert result["winners"] == ["deadline", "quick", "release"]
    assert result["scope"] == "scope cancelled"
    assert result["cancelled_scope"] == result["scope_id"]
    assert result["reason"] == "deadline passed"
    assert result["after"] == "after scope: scope cancelled"
    kinds = [event["event_type"] for event in history]
    for kind in ("CancellationScopeOpened", "ScopeCancellationRequested", "CancellationScopeRequested",
                 "CancellationScopeDeliveryPrepared", "CancellationScopeDelivered", "ActivityCancelled",
                 "ChildCancellationRequested", "WorkflowCompleted"):
        assert kind in kinds, kind
    assert kinds.count("TimerCancelled") == 2
    prepared = next(event for event in history if event["event_type"] == "CancellationScopeDeliveryPrepared")
    assert [member["cancellation_policy"] for member in prepared["payload"]["child_members"]] == [child_policy]
    requested = next(event for event in history if event["event_type"] == "ChildCancellationRequested")
    expected_outcome = "abandoned" if child_policy == "abandon" else "accepted"
    assert requested["payload"]["request_outcome"] == expected_outcome
    if child_policy == "wait_cancellation_completed":
        resolved = [event for event in history if event["event_type"] == "ChildCancellationResolved"]
        delivered = kinds.index("CancellationScopeDelivered")
        assert resolved and history.index(resolved[0]) < delivered
    # The last claim's history ends where the workflow completed. A cold
    # replay of it decides the same completion.
    claimed = worker.histories[queue]
    replayed = Replayer(workflows=[ScopeParentWorkflow]).replay(
        deepcopy(claimed), [child_policy], workflow_id=queue, run_id=handle.run_id, payload_codec="avro",
        cancellation_scopes=True,
    )
    assert [type(command).__name__ for command in replayed.commands] == ["CompleteWorkflow"]
    assert replayed.commands[0].result == result
    keep(f"scope-{child_policy}", claimed, workflow_id=queue, run_id=handle.run_id, input=[child_policy],
         public_history=history, result=result)


async def test_server_without_scopes_refuses_in_workflow_code(
    server_url: str, server_token: str, protocol: None,
) -> None:
    queue = f"py-scope-refused-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if await advertised(client):
            pytest.skip("Server advertises cancellation_scopes; the refusal needs one that does not")
        worker = scope_worker(client, queue)
        running = asyncio.create_task(worker.run())
        try:
            handle = await client.start_workflow(workflow_type=REFUSED, workflow_id=queue, task_queue=queue, input=[])
            assert await handle.result(timeout=60) == "cancellation_scope_execution_not_supported"
            history = await history_of(handle)
        finally:
            await worker.stop()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    kinds = [event["event_type"] for event in history]
    assert "CancellationScopeOpened" not in kinds
    print("refused on a Server without cancellation_scopes:", json.dumps(kinds))


__all__ = ["ActivityCancelled", "WorkflowFailed"]
