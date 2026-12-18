"""Live selection pairs added in Native 3.67.0 (sdk-python#582).

A two-member selection may race a timer against a child workflow, a group of
children or a condition wait, in or out of a cancellation scope, when the
Server lists the pair in ``server_capabilities.selection_member_pairs``. The
SDK leaves the pair check to the Server. Set ``DURABLE_WORKFLOW_SERVER_URL``
to such a Server. The receipt-ordered cases also need
``DW_ORDERED_CONDITION_WAIT_AUTHORING=1`` on the Server. Set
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
from durable_workflow.errors import WorkflowCancelled
from tests.integration.test_cancellation_scopes import RecordingWorker, history_of, keep

PAIRS = "tests.python-selection-pairs"
PAIR_CHILD = "tests.python-selection-pairs-child"
NEW_PAIRS = (["child", "timer"], ["group", "timer"], ["timer", "condition"])


@workflow.defn(name=PAIR_CHILD)
class PairChildWorkflow:
    def run(self, ctx: workflow.WorkflowContext, delay: int):  # type: ignore[no-untyped-def]
        if delay:
            try:
                yield ctx.start_timer(delay)
            except WorkflowCancelled:
                return "child cancelled"
        return f"child after {delay}s"


def members(ctx: workflow.WorkflowContext, case: str, ready: Any) -> dict[str, Any]:
    """The selection each case races; the member named first is expected to win."""
    policy = "try_cancel" if case.startswith("scoped-") else None
    pair = case.removeprefix("scoped-")

    def child(delay: int) -> Any:
        return ctx.start_child_workflow(PAIR_CHILD, [delay], cancellation_policy=policy)

    if pair == "child-beats-timer":
        return {"child": child(0), "delay": ctx.start_timer(3600)}
    if pair == "timer-beats-child":
        return {"delay": ctx.start_timer(1), "child": child(8)}
    if pair == "group-beats-timer":
        return {"children": [child(0), child(0)], "delay": ctx.start_timer(3600)}
    if pair == "timer-beats-group":
        return {"delay": ctx.start_timer(1), "children": [child(8), child(8)]}
    if pair == "condition-beats-timer":
        return {"ready": ctx.wait_condition(ready, key="ready"), "delay": ctx.start_timer(3600)}
    if pair == "timer-beats-condition":
        return {"delay": ctx.start_timer(1), "ready": ctx.wait_condition(ready, key="ready")}
    # ordered-*: a timed condition wait reads its inputs in receipt order.
    return {"delay": ctx.start_timer(2), "ready": ctx.wait_condition(ready, key="ready", timeout=3600)}


@workflow.defn(name=PAIRS)
class SelectionPairsWorkflow:
    """Each case races one of the new pairs and reports the winner and the loser."""

    def __init__(self) -> None:
        self.ready = False
        self.nudges = 0

    @workflow.signal("ready")
    def mark_ready(self) -> None:
        self.ready = True

    @workflow.signal("nudge")
    def nudge(self) -> None:
        """An input that leaves the condition false."""
        self.nudges += 1

    def run(self, ctx: workflow.WorkflowContext, case: str):  # type: ignore[no-untyped-def]
        outcome: dict[str, Any] = {"case": case}

        def race():  # type: ignore[no-untyped-def]
            first = yield ctx.select(members(ctx, case, lambda: self.ready))
            outcome["winner"] = first.key
            outcome["value"] = first.value
            return first

        if case.startswith("scoped-"):
            def body(scope: workflow.CancellationScope):  # type: ignore[no-untyped-def]
                outcome["scope_id"] = scope.scope_id
                first = yield from race()
                # The loser stays open in the scope; awaiting its handle is
                # where the scope's cancellation is delivered.
                yield scope.cancel("the race is over")
                (loser,) = first.remaining().values()
                try:
                    outcome["loser"] = yield loser
                except CancellationScopeCancelled as error:
                    outcome["cancelled"] = error.scope_id
                    return "cancelled at handle"
                return "handle resolved"

            outcome["scope"] = yield from ctx.cancellation_scope(body)
            return outcome
        first = yield from race()
        if case.startswith("ordered-"):
            return outcome
        (loser,) = first.remaining().values()
        if first.key == "delay":
            # A losing child, group or condition keeps running.
            outcome["loser"] = yield loser
        else:
            # A losing timer can be cancelled (Server #1808).
            yield loser.cancel()
        return outcome


def pairs_worker(client: Client, queue: str, name: str = "worker") -> RecordingWorker:
    worker = RecordingWorker(
        client, task_queue=queue, worker_id=f"{queue}-{name}",
        workflows=[SelectionPairsWorkflow, PairChildWorkflow], capabilities=["cooperative_cancellation"],
    )
    worker.histories = {}
    return worker


async def lists_new_pairs(client: Client) -> bool:
    info = await client.get_cluster_info()
    pairs = info["worker_protocol"]["server_capabilities"].get("selection_member_pairs") or []
    return all(pair in pairs or pair[::-1] in pairs for pair in NEW_PAIRS)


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


async def start_worker(worker: RecordingWorker) -> asyncio.Task[None]:
    running = asyncio.create_task(worker.run())
    # Register first, so the run's start records the worker's signal contract.
    for _ in range(200):
        if worker._registered:
            break
        await asyncio.sleep(0.05)
    return running


async def stop_worker(worker: RecordingWorker, running: asyncio.Task[None]) -> None:
    await worker.stop()
    running.cancel()
    await asyncio.gather(running, return_exceptions=True)


async def run_case(
    server_url: str, server_token: str, case: str,
) -> tuple[Any, list[dict[str, Any]], list[dict[str, Any]], Any]:
    """Run one case; returns the handle, the public history, the last claim's history and the result."""
    queue = f"py-pairs-{case}-{uuid.uuid4().hex[:8]}"
    async with Client(server_url, token=server_token, namespace="default") as client:
        if not await lists_new_pairs(client):
            pytest.skip("Server does not list the child/timer, group/timer and timer/condition selection pairs")
        worker = pairs_worker(client, queue)
        running = await start_worker(worker)
        claims = worker.histories
        try:
            handle = await client.start_workflow(workflow_type=PAIRS, workflow_id=queue, task_queue=queue,
                                                 input=[case])
            if case.startswith("ordered-"):
                opened = await until(handle, "ConditionWaitOpened")
                if payloads(opened, "ConditionWaitOpened")[0].get("condition_wait_input_order") != (
                    "durable_receipt_order"
                ):
                    pytest.skip("Server did not grant receipt-ordered condition authoring")
                # Hold the run with no worker, so the signal and the timer
                # fire both reach the next task.
                await stop_worker(worker, running)
                await handle.signal("ready" if case == "ordered-condition-wins" else "nudge")
                await until(handle, "SelectionCandidateReady")
                worker = pairs_worker(client, queue, "replacement")
                running = await start_worker(worker)
                claims = worker.histories
            elif case.endswith("condition-beats-timer"):
                await until(handle, "ConditionWaitOpened")
                await handle.signal("ready")
            elif case == "timer-beats-condition":
                await until(handle, "SelectionResolved")
                await handle.signal("ready")
            result = await handle.result(timeout=120)
            history = await history_of(handle)
        finally:
            await stop_worker(worker, running)
    return handle, history, claims[handle.workflow_id], result


def replay_claim(claimed: list[dict[str, Any]], handle: Any, case: str) -> Any:
    return Replayer(workflows=[SelectionPairsWorkflow]).replay(
        deepcopy(claimed), [case], workflow_id=handle.workflow_id, run_id=handle.run_id, payload_codec="avro",
        cancellation_scopes=True,
    )


def winner_of(history: list[dict[str, Any]]) -> dict[str, Any]:
    (resolved,) = payloads(history, "SelectionResolved")
    return resolved


def finish(case: str, handle: Any, history: list[dict[str, Any]], claimed: list[dict[str, Any]], result: Any) -> None:
    replayed = replay_claim(claimed, handle, case)
    # A winning child, group or condition cancels the losing timer in the
    # task that completes the run.
    cancels = ["CancelDurableOperation"] if case.endswith("-beats-timer") and not case.startswith("scoped-") else []
    assert [type(command).__name__ for command in replayed.commands] == [*cancels, "CompleteWorkflow"]
    assert replayed.commands[-1].result == result
    keep(f"selection-pair-{case}", claimed, workflow_id=handle.workflow_id, run_id=handle.run_id, input=[case],
         public_history=history, result=result)


@pytest.mark.parametrize("case", ["child-beats-timer", "group-beats-timer", "condition-beats-timer"])
async def test_a_timer_that_loses_to_a_child_a_group_or_a_condition_is_cancelled(
    server_url: str, server_token: str, protocol: None, case: str,
) -> None:
    handle, history, claimed, result = await run_case(server_url, server_token, case)
    winner = winner_of(history)
    kind = case.split("-")[0]
    assert winner["operation_kind"] == kind
    assert result["winner"] == {"child": "child", "group": "children", "condition": "ready"}[kind]
    assert result["value"] == {"child": "child after 0s", "group": ["child after 0s", "child after 0s"],
                               "condition": True}[kind]
    (cancelled,) = payloads(history, "SelectionOperationCancelled")
    assert cancelled["operation_kind"] == "timer"
    assert cancelled["member_index"] == 1
    assert len(payloads(history, "TimerCancelled")) == 1
    assert "TimerFired" not in kinds_of(history)
    finish(case, handle, history, claimed, result)


@pytest.mark.parametrize("case", ["timer-beats-child", "timer-beats-group", "timer-beats-condition"])
async def test_a_timer_can_win_while_its_child_group_or_condition_keeps_running(
    server_url: str, server_token: str, protocol: None, case: str,
) -> None:
    handle, history, claimed, result = await run_case(server_url, server_token, case)
    winner = winner_of(history)
    assert winner["operation_kind"] == "timer"
    assert result["winner"] == "delay"
    # The loser was not cancelled, and its later outcome is its handle's result.
    assert "SelectionOperationCancelled" not in kinds_of(history)
    assert result["loser"] == {"child": "child after 8s", "group": ["child after 8s", "child after 8s"],
                               "condition": True}[case.split("-")[-1]]
    kinds = kinds_of(history)
    assert kinds.index("SelectionResolved") < max(
        index for index, kind in enumerate(kinds)
        if kind in {"ChildRunCompleted", "ConditionWaitSatisfied"}
    )
    finish(case, handle, history, claimed, result)


@pytest.mark.parametrize("case", ["ordered-condition-wins", "ordered-timer-wins"])
async def test_a_receipt_ordered_condition_decides_before_a_racing_timer(
    server_url: str, server_token: str, protocol: None, case: str,
) -> None:
    handle, history, claimed, result = await run_case(server_url, server_token, case)
    kinds = kinds_of(history)
    (candidate,) = payloads(history, "SelectionCandidateReady")
    assert candidate["operation_kind"] == "timer"
    assert candidate["resolution_event_type"] == "TimerFired"
    # The signal was received before the timer fired; the condition decides first.
    assert kinds.index("SignalReceived") < kinds.index("TimerFired") < kinds.index("SelectionCandidateReady")
    assert kinds.index("SelectionCandidateReady") < kinds.index("SelectionResolved")
    winner = winner_of(history)
    if case == "ordered-condition-wins":
        assert winner["operation_kind"] == "condition"
        assert winner["resolution_event_type"] == "ConditionWaitSatisfied"
        assert result["winner"] == "ready" and result["value"] is True
    else:
        assert winner["operation_kind"] == "timer"
        assert winner["resolution_event_type"] == "TimerFired"
        assert result["winner"] == "delay"
    finish(case, handle, history, claimed, result)


@pytest.mark.parametrize("case", [
    "scoped-child-beats-timer", "scoped-timer-beats-child", "scoped-timer-beats-group",
    "scoped-timer-beats-condition",
])
async def test_a_scope_cancels_the_loser_of_a_new_pair_at_its_handle(
    server_url: str, server_token: str, protocol: None, case: str,
) -> None:
    handle, history, claimed, result = await run_case(server_url, server_token, case)
    scope_id = result["scope_id"]
    assert result["scope"] == "cancelled at handle"
    assert result["cancelled"] == scope_id
    assert result["winner"] == ("child" if case == "scoped-child-beats-timer" else "delay")
    (delivered,) = payloads(history, "CancellationScopeDelivered")
    assert delivered["call_kind"] == "selection_handle"
    (prepared,) = payloads(history, "CancellationScopeDeliveryPrepared")
    loser = case.split("-")[-1]
    if loser == "timer":
        assert [payload["cancellation_scope"]["schema"] for payload in payloads(history, "TimerCancelled")] == [
            "durable-workflow.scoped-timer-cancellation/v1",
        ]
    elif loser == "condition":
        (cancelled,) = payloads(history, "ConditionWaitCancelled")
        assert cancelled["cancellation_scope"]["scope_id"] == scope_id
    else:
        requested = payloads(history, "ChildCancellationRequested")
        assert len(requested) == (2 if loser == "group" else 1)
        assert len(prepared["child_members"]) == len(requested)
    finish(case, handle, history, claimed, result)
