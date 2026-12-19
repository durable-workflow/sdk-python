"""Live scoped condition waits against Native 3.63.0 and later (sdk-python#563).

Set ``DURABLE_WORKFLOW_SERVER_URL`` to a Server whose ``cancellation_scopes``
capability lists ``condition_wait`` in ``member_kinds``. Set
``DURABLE_WORKFLOW_SCOPE_HISTORY_DIR`` to keep each finished run's history
for the replay corpus.
"""

from __future__ import annotations

import asyncio
import uuid
from copy import deepcopy
from typing import Any

import pytest

from durable_workflow import CancellationScopeCancelled, Client, Replayer, Worker, workflow
from durable_workflow.errors import WorkflowCancelled
from tests.integration.test_cancellation_scopes import history_of, keep

WAITS = "tests.python-scope-waits"
QUICK = "tests.python-scope-waits-child"


@workflow.defn(name=QUICK)
class QuickChildWorkflow:
    def run(self, ctx: workflow.WorkflowContext):  # type: ignore[no-untyped-def]
        yield ctx.side_effect(lambda: "child")
        return "child done"


@workflow.defn(name=WAITS)
class ScopeWaitsWorkflow:
    """Each case cancels a scope that holds a condition wait."""

    def __init__(self) -> None:
        self.ready = False

    @workflow.signal("ready")
    def mark_ready(self) -> None:
        self.ready = True

    def run(self, ctx: workflow.WorkflowContext, case: str):  # type: ignore[no-untyped-def]
        outcome: dict[str, Any] = {"case": case}

        def body(scope: workflow.CancellationScope):  # type: ignore[no-untyped-def]
            outcome["scope_id"] = scope.scope_id
            if case == "direct":
                # The request and the wait go out together; the next task
                # cancels the open wait and fences its timeout.
                yield scope.cancel("stop waiting")
                try:
                    yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=3600)
                except CancellationScopeCancelled as error:
                    outcome["cancelled"] = error.scope_id
                    return "cancelled at wait"
                return "wait resolved"
            if case == "nested":
                # Cancelling the outer scope reaches the wait in its
                # unshielded inner scope.
                def inner(_: workflow.CancellationScope):  # type: ignore[no-untyped-def]
                    yield scope.cancel("stop the outer scope")
                    try:
                        yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=3600)
                    except CancellationScopeCancelled as error:
                        outcome["cancelled"] = error.scope_id
                        return "inner cancelled"
                    return "wait resolved"

                outcome["inner"] = yield from ctx.cancellation_scope(inner)
                return "cancelled at wait"
            if case == "resolved":
                outcome["waited"] = yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=3600)
                yield scope.cancel("after the wait resolved")
                try:
                    yield ctx.start_timer(3600)
                except CancellationScopeCancelled as error:
                    outcome["cancelled"] = error.scope_id
                    return "cancelled at timer"
                return "timer fired"
            if case == "run":
                try:
                    yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=3600)
                except CancellationScopeCancelled as error:
                    outcome["cancelled"] = error.scope_id
                    return "cancelled by the run"
                return "wait resolved"
            # handle, kept and timer: the child wins a selection and leaves
            # its scoped condition wait open.
            first = yield ctx.select({
                "child": ctx.start_child_workflow(QUICK, [], cancellation_policy="try_cancel"),
                "ready": ctx.wait_condition(lambda: self.ready, key="ready", timeout=3600),
            })
            outcome["winner"] = first.key
            yield scope.cancel("the child finished first")
            if case == "timer":
                try:
                    yield ctx.start_timer(3600)
                except CancellationScopeCancelled:
                    outcome["timer"] = "cancelled"
            try:
                yield first.handles["ready"]
            except CancellationScopeCancelled as error:
                outcome["cancelled"] = error.scope_id
                return "cancelled at handle"
            return "handle resolved"

        outcome["scope"] = yield from ctx.cancellation_scope(body)
        if case == "run":
            # The run's own cancellation is delivered at its next wait.
            yield ctx.start_timer(3600)
        # A signal after the fence is not applied to the cancelled wait. The
        # next wait sees the state its handler set.
        outcome["after"] = yield ctx.wait_condition(lambda: self.ready, key="after", timeout=3600)
        return outcome


class HoldingWorker(Worker):
    """Keeps each claim's history, and can hold the claim that follows the child."""

    histories: dict[str, list[dict[str, Any]]]
    holds: dict[str, tuple[asyncio.Event, asyncio.Event]]

    async def _replay_workflow_claim(self, cls: type, task: dict[str, Any], *args: Any, **kwargs: Any) -> Any:
        workflow_id = str(task.get("workflow_id"))
        kinds = {event.get("event_type") for event in task.get("history_events") or []}
        hold = self.holds.get(workflow_id)
        if hold is not None and "SelectionResolved" in kinds and "ScopeCancellationRequested" not in kinds:
            held, release = hold
            held.set()
            await release.wait()
            self.holds.pop(workflow_id, None)
        outcome, history = await super()._replay_workflow_claim(cls, task, *args, **kwargs)
        self.histories[workflow_id] = deepcopy(history)
        return outcome, history


def waits_worker(client: Client, queue: str) -> HoldingWorker:
    worker = HoldingWorker(
        client, task_queue=queue, worker_id=queue + "-worker",
        workflows=[ScopeWaitsWorkflow, QuickChildWorkflow], capabilities=["cooperative_cancellation"],
    )
    worker.histories = {}
    worker.holds = {}
    return worker


async def lists_condition_waits(client: Client) -> bool:
    info = await client.get_cluster_info()
    block = info["worker_protocol"]["server_capabilities"].get("cancellation_scopes")
    return isinstance(block, dict) and "condition_wait" in (block.get("member_kinds") or [])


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


async def run_case(server_url: str, server_token: str, case: str) -> tuple[Any, list[dict[str, Any]], HoldingWorker,
                                                                           Any]:
    queue = f"py-scope-wait-{case}-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if not await lists_condition_waits(client):
            pytest.skip("Server does not list condition_wait as a cancellation scope member")
        worker = waits_worker(client, queue)
        held, release = asyncio.Event(), asyncio.Event()
        if case == "kept":
            worker.holds[queue] = (held, release)
        running = asyncio.create_task(worker.run())
        try:
            # Register first, so the run's start captures the worker's signal
            # contract and Native gives each signal its own task.
            for _ in range(200):
                if worker._registered:
                    break
                await asyncio.sleep(0.05)
            handle = await client.start_workflow(workflow_type=WAITS, workflow_id=queue, task_queue=queue, input=[case])
            result: Any
            if case == "resolved":
                await until(handle, "ConditionWaitOpened")
                await handle.signal("ready")
            elif case == "kept":
                # The signal reaches the wait while the claim that requests
                # the scope's cancellation is still open, so it is received
                # before the fence.
                await asyncio.wait_for(held.wait(), timeout=60)
                await handle.signal("ready")
                await until(handle, "SignalReceived")
                release.set()
            elif case == "run":
                await until(handle, "ConditionWaitOpened")
                await handle.request_cancellation(reason="stop the run", cleanup_timeout_seconds=120)
            if case in {"direct", "handle", "timer", "nested"}:
                # A late signal: sent after the fence, it stays buffered for
                # the next wait.
                await until(handle, "ConditionWaitCancelled")
                await until(handle, "CancellationScopeDelivered")
                await handle.signal("ready")
            if case == "run":
                with pytest.raises(WorkflowCancelled):
                    await handle.result(timeout=120)
                result = None
            else:
                result = await handle.result(timeout=120)
            history = await history_of(handle)
        finally:
            await worker.stop()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
    return handle, history, worker, result


def assert_fenced_wait(history: list[dict[str, Any]], scope_id: str) -> None:
    """The scope's delivery cancelled its open condition wait and fenced the timeout in one step."""
    kinds = kinds_of(history)
    opened = [payload for payload in payloads(history, "ConditionWaitOpened")
              if payload.get("cancellation_scope_id") == scope_id]
    assert len(opened) == 1, kinds
    cancelled = payloads(history, "ConditionWaitCancelled")
    assert len(cancelled) == 1, kinds
    assert cancelled[0]["condition_wait_id"] == opened[0]["condition_wait_id"]
    block = cancelled[0]["cancellation_scope"]
    assert block["schema"] == "durable-workflow.scoped-wait-cancellation/v1"
    assert block["scope_id"] == scope_id
    timeout = next(payload for payload in payloads(history, "TimerScheduled")
                   if payload.get("condition_wait_id") == opened[0]["condition_wait_id"])
    assert timeout["cancellation_scope_id"] == scope_id
    fences = [payload for payload in payloads(history, "TimerCancelled")
              if payload.get("timer_id") == timeout["timer_id"]]
    assert len(fences) == 1
    assert fences[0]["cancellation_scope"]["schema"] == "durable-workflow.scoped-timer-cancellation/v1"
    assert cancelled[0]["timer_id"] == timeout["timer_id"]
    assert "TimerFired" not in [kind for kind, event in zip(kinds, history, strict=True)
                                if event["payload"].get("timer_id") == timeout["timer_id"]]
    prepared = payloads(history, "CancellationScopeDeliveryPrepared")[0]
    assert [(member["kind"], member["wait_id"], member["timer_id"]) for member in prepared["wait_members"]] == [
        ("condition", opened[0]["condition_wait_id"], timeout["timer_id"]),
    ]
    # The fence comes between the preparation and the delivery.
    assert (kinds.index("CancellationScopeDeliveryPrepared") < kinds.index("ConditionWaitCancelled")
            < kinds.index("CancellationScopeDelivered"))


def assert_late_signal_buffered(history: list[dict[str, Any]], scope_id: str) -> None:
    """No condition the scope cancelled is satisfied; the root wait after the scope is."""
    scoped = {payload["condition_wait_id"] for payload in payloads(history, "ConditionWaitOpened")
              if payload.get("cancellation_scope_id") == scope_id}
    satisfied = {payload["condition_wait_id"] for payload in payloads(history, "ConditionWaitSatisfied")}
    assert not scoped & satisfied
    after = [payload for payload in payloads(history, "ConditionWaitOpened") if payload.get("condition_key") == "after"]
    assert after and after[-1]["condition_wait_id"] in satisfied


def claim_commands(history: list[dict[str, Any]]) -> list[str]:
    """The commands the run's last claim sent.

    Under receipt-ordered authoring (``DW_ORDERED_CONDITION_WAIT_AUTHORING=1``)
    the root ``after`` wait is ordered, and the last claim decides it before
    it completes the run (sdk-python#583).
    """
    ordered = any(payload.get("condition_key") == "after"
                  and payload.get("condition_wait_input_order") == "durable_receipt_order"
                  for payload in payloads(history, "ConditionWaitOpened"))
    return ["_ResolveConditionWait", "CompleteWorkflow"] if ordered else ["CompleteWorkflow"]


def replay_claim(worker: HoldingWorker, handle: Any, case: str) -> Any:
    claimed = worker.histories[handle.workflow_id]
    return Replayer(workflows=[ScopeWaitsWorkflow]).replay(
        deepcopy(claimed), [case], workflow_id=handle.workflow_id, run_id=handle.run_id, payload_codec="avro",
        cancellation_scopes=True,
    )


@pytest.mark.parametrize("case", ["direct", "handle", "timer"])
async def test_a_cancelled_scope_cancels_its_open_condition_wait_and_fences_its_timeout(
    server_url: str, server_token: str, protocol: None, case: str,
) -> None:
    handle, history, worker, result = await run_case(server_url, server_token, case)
    scope_id = result["scope_id"]
    expected = {"direct": "cancelled at wait", "handle": "cancelled at handle", "timer": "cancelled at handle"}[case]
    assert result["scope"] == expected
    assert result["cancelled"] == scope_id
    assert result["after"] is True
    if case != "direct":
        assert result["winner"] == "child"
    if case == "timer":
        assert result["timer"] == "cancelled"
    assert_fenced_wait(history, scope_id)
    assert_late_signal_buffered(history, scope_id)
    delivered = payloads(history, "CancellationScopeDelivered")[0]
    assert delivered["call_kind"] == {"direct": "condition", "handle": "selection_handle", "timer": "timer"}[case]
    replayed = replay_claim(worker, handle, case)
    assert [type(command).__name__ for command in replayed.commands] == claim_commands(history)
    assert replayed.commands[-1].result == result
    keep(f"scope-wait-{case}", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=[case], public_history=history, result=result)


async def test_cancelling_a_scope_reaches_a_condition_wait_in_its_inner_scope(
    server_url: str, server_token: str, protocol: None,
) -> None:
    handle, history, worker, result = await run_case(server_url, server_token, "nested")
    outer = result["scope_id"]
    inner = next(payload["scope_id"] for payload in payloads(history, "CancellationScopeOpened")
                 if payload["parent_scope_id"] == outer)
    assert result["inner"] == "inner cancelled"
    assert result["cancelled"] == inner
    assert result["after"] is True
    prepared = payloads(history, "CancellationScopeDeliveryPrepared")[0]
    assert prepared["scope_id"] == outer and prepared["wait_members"] == []
    (descendant,) = prepared["descendant_members"]
    assert descendant["scope_id"] == inner
    assert [member["kind"] for member in descendant["wait_members"]] == ["condition"]
    cancelled = payloads(history, "ConditionWaitCancelled")
    assert len(cancelled) == 1
    assert cancelled[0]["condition_wait_id"] == descendant["wait_members"][0]["wait_id"]
    assert_late_signal_buffered(history, inner)
    replayed = replay_claim(worker, handle, "nested")
    assert [type(command).__name__ for command in replayed.commands] == claim_commands(history)
    assert replayed.commands[-1].result == result
    keep("scope-wait-nested", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=["nested"], public_history=history, result=result)


async def test_a_condition_wait_resolved_before_the_cancellation_keeps_its_result(
    server_url: str, server_token: str, protocol: None,
) -> None:
    handle, history, worker, result = await run_case(server_url, server_token, "resolved")
    scope_id = result["scope_id"]
    assert result["waited"] is True
    assert result["scope"] == "cancelled at timer"
    assert result["cancelled"] == scope_id
    kinds = kinds_of(history)
    assert "ConditionWaitCancelled" not in kinds
    prepared = payloads(history, "CancellationScopeDeliveryPrepared")[0]
    assert [member["kind"] for member in prepared["wait_members"]] == ["condition"]
    satisfied = payloads(history, "ConditionWaitSatisfied")
    assert prepared["wait_members"][0]["wait_id"] in {payload["condition_wait_id"] for payload in satisfied}
    assert payloads(history, "CancellationScopeDelivered")[0]["call_kind"] == "timer"
    replayed = replay_claim(worker, handle, "resolved")
    assert replayed.commands[0].result == result
    keep("scope-wait-resolved", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=["resolved"], public_history=history, result=result)


async def test_a_signal_received_before_the_fence_is_applied_by_a_later_task(
    server_url: str, server_token: str, protocol: None,
) -> None:
    handle, history, worker, result = await run_case(server_url, server_token, "kept")
    scope_id = result["scope_id"]
    kinds = kinds_of(history)
    # The signal was received before the scope's cancellation was requested.
    assert kinds.index("SignalReceived") < kinds.index("ScopeCancellationRequested")
    assert result["scope"] == "cancelled at handle"
    assert result["cancelled"] == scope_id
    # Its handler ran, so the wait after the scope needs no signal.
    assert result["after"] is True
    assert_fenced_wait(history, scope_id)
    scoped = {payload["condition_wait_id"] for payload in payloads(history, "ConditionWaitOpened")
              if payload.get("cancellation_scope_id") == scope_id}
    assert not scoped & {payload["condition_wait_id"] for payload in payloads(history, "ConditionWaitSatisfied")}
    assert "SignalApplied" in kinds or "MessageCursorAdvanced" in kinds
    replayed = replay_claim(worker, handle, "kept")
    assert [type(command).__name__ for command in replayed.commands] == claim_commands(history)
    assert replayed.commands[-1].result == result
    keep("scope-wait-kept", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=["kept"], public_history=history, result=result)


async def test_a_run_cancellation_reaches_a_scoped_condition_wait(
    server_url: str, server_token: str, protocol: None,
) -> None:
    handle, history, worker, _ = await run_case(server_url, server_token, "run")
    kinds = kinds_of(history)
    scope_id = payloads(history, "CancellationScopeOpened")[0]["scope_id"]
    assert_fenced_wait(history, scope_id)
    assert payloads(history, "CancellationScopeDelivered")[0]["call_kind"] == "condition"
    assert "CooperativeCancellationDelivered" in kinds
    assert kinds[-1] == "WorkflowCancelled"
    keep("scope-wait-run", worker.histories[handle.workflow_id], workflow_id=handle.workflow_id,
         run_id=handle.run_id, input=["run"], public_history=history, result=None)
