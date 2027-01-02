"""The requests a worker makes for a cancellation scope while it holds a workflow task (sdk-python#635, #638)."""

from __future__ import annotations

import json
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from durable_workflow import WorkflowStreamAppendItem, activity, serializer, workflow
from durable_workflow._cancellation_scope_history import (
    CancellationScopeBudget,
    CancellationScopeDeliveryReceipt,
)
from durable_workflow.client import Client
from durable_workflow.errors import InvalidArgument, ServerError
from durable_workflow.worker import Worker
from tests.cancelled_group_workflow import CancelledGroupWorkflow
from tests.cancelled_loser_workflow import CancelledLoserWorkflow, charge
from tests.test_cancellation_scope_authoring import event, started
from tests.test_cancelled_groups import recorded, replay

LOST = [TimeoutError(), httpx.ReadTimeout("late"), httpx.ConnectError("refused"), ServerError(503, {})]


@workflow.defn(name="tests.scope-after-a-side-effect")
class ScopeAfterASideEffect:
    def run(self, ctx: Any) -> Any:
        yield ctx.side_effect(lambda: 7)

        def body() -> Any:
            return (yield ctx.start_timer(60))

        return (yield from ctx.cancellation_scope(body))


@activity.defn(name="tests.local")
async def local() -> str:
    return "ran"


@workflow.defn(name="tests.scope-after-a-local-activity")
class ScopeAfterALocalActivity:
    def run(self, ctx: Any) -> Any:
        yield ctx.local_activity("tests.local", [])

        def body() -> Any:
            return (yield ctx.start_timer(60))

        return (yield from ctx.cancellation_scope(body))


def scope_worker(*workflows: type) -> tuple[Worker, AsyncMock]:
    client = AsyncMock(spec=Client)
    client.namespace = "tenant"
    client.complete_workflow_task = AsyncMock(return_value={"outcome": "completed"})
    client.fail_workflow_task = AsyncMock(return_value={"outcome": "failed"})
    worker = Worker(client, task_queue="queue", workflows=list(workflows), activities=[], worker_id="worker")
    worker._cooperative_cancellation = True
    return worker, client


def task(history: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "task_id": "task-one", "workflow_type": "tests.scope-after-a-side-effect", "workflow_id": "workflow-one",
        "run_id": "run-one", "workflow_task_attempt": 1, "history_events": history,
        "arguments": serializer.encode([], codec="avro"), "payload_codec": "avro",
        # Nothing is repeated once the lease is over.
        "_lease_until": 0.0,
    }


def side_effect(index: int = 2) -> dict[str, Any]:
    return event("SideEffectRecorded", {"sequence": 1, "result": serializer.envelope(7, codec="avro")}, index)


def histories(worker: Worker, monkeypatch: pytest.MonkeyPatch, *pages: list[dict[str, Any]]) -> None:
    monkeypatch.setattr(worker, "_load_workflow_claim_history", AsyncMock(side_effect=pages))


async def test_the_steps_before_a_scope_are_committed_on_the_same_task(monkeypatch: pytest.MonkeyPatch) -> None:
    worker, client = scope_worker(ScopeAfterASideEffect)
    recorded_step = [started(), side_effect()]
    histories(worker, monkeypatch, [started()], recorded_step)
    client.checkpoint_cancellation_scope_prefix_on_claim.return_value = {"history_refresh_page_token": "MA=="}
    client.open_cancellation_scope_on_claim.side_effect = TimeoutError
    await worker._run_workflow_task(task([started()]))
    # A completion with only the side effect would bring the run no next task.
    client.complete_workflow_task.assert_not_called()
    checkpoint = client.checkpoint_cancellation_scope_prefix_on_claim.call_args.kwargs
    assert checkpoint["start_sequence"] == 1
    assert [command["type"] for command in checkpoint["commands"]] == ["record_side_effect"]
    assert client.open_cancellation_scope_on_claim.call_args.kwargs["sequence"] == 2


async def test_a_local_activity_before_a_scope_is_committed_on_the_same_task(monkeypatch: pytest.MonkeyPatch) -> None:
    worker, client = scope_worker(ScopeAfterALocalActivity)
    worker.activities["tests.local"] = local
    monkeypatch.setattr(worker, "_renew_local_workflow_lease", AsyncMock(return_value=False))
    histories(worker, monkeypatch, [started()], [started()])
    client.checkpoint_cancellation_scope_prefix_on_claim.return_value = {}
    await worker._run_workflow_task({**task([started()]), "workflow_type": "tests.scope-after-a-local-activity"})
    # A completion with only the local activity would bring the run no next task.
    client.complete_workflow_task.assert_not_called()
    checkpoint = client.checkpoint_cancellation_scope_prefix_on_claim.call_args.kwargs
    assert [command["type"] for command in checkpoint["commands"]] == ["record_local_activity"]


@workflow.defn(name="tests.code-after-a-condition")
class CodeAfterACondition:
    def run(self, ctx: Any, timeout: int | None, step: str) -> Any:
        ready = yield ctx.wait_condition(lambda: True, key="ready", timeout=timeout)
        if step == "side effect":
            yield ctx.side_effect(lambda: RAN.append("side effect"))
        else:
            yield ctx.local_activity("tests.counted", [])
        return ready


RAN: list[str] = []


@activity.defn(name="tests.counted")
async def counted() -> None:
    RAN.append("local activity")


@pytest.mark.parametrize("step", ["local activity", "side effect"])
@pytest.mark.parametrize(("timeout", "ended"), [(5, False), (5, True), (None, False)])
async def test_the_end_of_a_condition_that_can_be_refused_is_recorded_before_code_runs(
    monkeypatch: pytest.MonkeyPatch, step: str, timeout: int | None, ended: bool,
) -> None:
    RAN.clear()
    worker, client = scope_worker(CodeAfterACondition)
    worker.activities["tests.counted"] = counted
    monkeypatch.setattr(worker, "_renew_local_workflow_lease", AsyncMock(return_value=False))
    opened = {"sequence": 1, "condition_wait_id": "wait-one", "condition_key": "ready"}
    waiting = [started(), event("ConditionWaitOpened", {**opened, "timeout_seconds": timeout}, 2)]
    satisfied = event("ConditionWaitSatisfied", opened, 3)
    before: list[list[str]] = []

    async def checkpoint(**_request: Any) -> dict[str, Any]:
        before.append(list(RAN))
        if ended:
            raise ServerError(409, {"reason": "condition_wait_ended"})
        return {}

    client.checkpoint_cancellation_scope_prefix_on_claim.side_effect = checkpoint
    histories(worker, monkeypatch, waiting, [*waiting, satisfied])
    start = {**task(waiting), "workflow_type": "tests.code-after-a-condition"}
    await worker._run_workflow_task({**start, "arguments": serializer.encode([timeout, step], codec="avro")})
    client.fail_workflow_task.assert_not_called()
    # A condition without a limit can't be refused, so it costs no request.
    assert before == ([] if timeout is None else [[]])
    assert not RAN if ended else [step] == RAN
    assert client.complete_workflow_task.called is not ended
    if timeout is not None:
        request = client.checkpoint_cancellation_scope_prefix_on_claim.call_args.kwargs
        assert request["start_sequence"] == 2
        assert request["commands"] == [{"type": "resolve_condition_wait", "sequence": 1}]


@workflow.defn(name="tests.step-before-a-local-activity")
class StepBeforeALocalActivity:
    def run(self, ctx: Any, step: str) -> Any:
        yield ctx.local_activity("tests.counted", [])
        yield STEPS[step](ctx)
        yield ctx.local_activity("tests.counted", [])
        return "done"


STEPS: dict[str, Callable[[Any], Any]] = {
    "search attribute": lambda ctx: ctx.upsert_search_attributes({"Stage": "x"}),
    "memo": lambda ctx: ctx.upsert_memo({"stage": "x"}),
    "condition": lambda ctx: ctx.wait_condition(lambda: True, key="ready"),
    "stream": lambda ctx: ctx.append_workflow_stream("out", [WorkflowStreamAppendItem("x")]),
    "patch with a space": lambda ctx: ctx.patched("fix "),
    "side effect": lambda ctx: ctx.side_effect(lambda: 1),
    "patch": lambda ctx: ctx.patched("fix"),
    "history budget": lambda ctx: ctx.history_budget(),
}


@pytest.mark.parametrize("step", STEPS)
async def test_no_local_activity_runs_behind_a_step_that_the_server_can_refuse(
    monkeypatch: pytest.MonkeyPatch, step: str,
) -> None:
    RAN.clear()
    worker, client = scope_worker(StepBeforeALocalActivity)
    worker.activities["tests.counted"] = counted
    monkeypatch.setattr(worker, "_renew_local_workflow_lease", AsyncMock(return_value=False))
    refusal = ServerError(422, {"reason": "validation_failed", "message": "not this one"})
    client.checkpoint_cancellation_scope_prefix_on_claim.side_effect = refusal
    history = [started()]
    histories(worker, monkeypatch, history)
    await worker._run_workflow_task({
        **task(history), "workflow_type": "tests.step-before-a-local-activity",
        "arguments": serializer.encode([step], codec="avro"),
    })
    if step in ("side effect", "patch", "history budget"):
        client.checkpoint_cancellation_scope_prefix_on_claim.assert_not_called()
        assert len(RAN) == 2
        return
    assert len(RAN) == 1
    request = client.checkpoint_cancellation_scope_prefix_on_claim.call_args.kwargs
    assert (request["start_sequence"], request["commands"][0]["type"]) == (1, "record_local_activity")
    client.complete_workflow_task.assert_not_called()
    assert "not this one" in client.fail_workflow_task.call_args.kwargs["message"]


async def test_cancelling_the_loser_of_a_race_does_not_count_as_a_step(monkeypatch: pytest.MonkeyPatch) -> None:
    fixture = json.loads(
        (Path(__file__).parent / "fixtures/replay_regressions/cancelled-loser-before-a-local-activity.json").read_text()
    )
    history = fixture["history"]
    ended = next(index for index, item in enumerate(history) if item["event_type"] == "ConditionWaitSatisfied")
    worker, client = scope_worker(CancelledLoserWorkflow)
    worker.activities["tests.charge"] = charge
    monkeypatch.setattr(worker, "_renew_local_workflow_lease", AsyncMock(return_value=False))
    client.checkpoint_cancellation_scope_prefix_on_claim.return_value = {}
    histories(worker, monkeypatch, history[:ended], history[:ended + 1])
    await worker._run_workflow_task({
        **task(history[:ended]), "workflow_type": "tests.cancelled-loser", "run_id": fixture["workflow"]["run_id"],
    })
    client.fail_workflow_task.assert_not_called()
    request = client.checkpoint_cancellation_scope_prefix_on_claim.call_args.kwargs
    # The Server refuses any other start, and the run would stand still.
    assert request["start_sequence"] == 4
    assert request["commands"] == [{"type": "resolve_condition_wait", "sequence": 3}]
    sent = client.complete_workflow_task.call_args.kwargs["commands"]
    assert [command["type"] for command in sent] == [
        "cancel_selection_operation", "record_local_activity", "complete_workflow",
    ]


@workflow.defn(name="tests.scope-after-a-cancelled-loser")
class ScopeAfterACancelledLoser(CancelledLoserWorkflow):
    def run(self, ctx: Any) -> Any:
        race = yield ctx.select([ctx.schedule_activity("tests.idle", [], queue="nobody"), ctx.start_timer(1)])
        yield ctx.wait_condition(lambda: self.ready, key="ready", timeout=60)
        yield race.handles[0].cancel()

        def body() -> Any:
            return (yield ctx.start_timer(60))

        return (yield from ctx.cancellation_scope(body))


async def test_a_loser_s_cancellation_is_recorded_before_a_scope_opens(monkeypatch: pytest.MonkeyPatch) -> None:
    fixture = json.loads(
        (Path(__file__).parent / "fixtures/replay_regressions/cancelled-loser-before-a-local-activity.json").read_text()
    )
    history = fixture["history"]
    satisfied = next(index for index, item in enumerate(history) if item["event_type"] == "ConditionWaitSatisfied")
    for item in history:  # this class has the condition at another place in the code
        item["payload"].pop("condition_definition_fingerprint", None)
    worker, client = scope_worker(ScopeAfterACancelledLoser)
    histories(worker, monkeypatch, history[:satisfied + 1], history[:satisfied + 1])
    client.checkpoint_cancellation_scope_prefix_on_claim.return_value = {}
    await worker._run_workflow_task({
        **task(history[:satisfied + 1]), "workflow_type": "tests.scope-after-a-cancelled-loser",
        "run_id": fixture["workflow"]["run_id"],
    })
    # A completion with this step alone brings no next task while another step is open.
    client.complete_workflow_task.assert_not_called()
    request = client.checkpoint_cancellation_scope_prefix_on_claim.call_args.kwargs
    assert request["start_sequence"] == 4
    assert [command["type"] for command in request["commands"]] == ["cancel_selection_operation"]


async def test_two_checkpoints_from_the_same_step_have_ids_of_their_own(monkeypatch: pytest.MonkeyPatch) -> None:
    client, sent = Client("http://server", namespace="tenant"), []

    async def request(_method: str, _path: str, *, json: dict[str, Any], **_options: Any) -> None:
        sent.append(json["checkpoint_id"])

    monkeypatch.setattr(client, "_request", request)
    # The end of a condition wait takes no step.
    for commands in ([{"type": "resolve_condition_wait", "sequence": 3}], [{"type": "record_side_effect"}]):
        for _repeat in range(2):
            with pytest.raises(ServerError):
                await client.checkpoint_cancellation_scope_prefix_on_claim(
                    task_id="task", run_id="run", lease_owner="worker", workflow_task_attempt=1, start_sequence=7,
                    commands=commands,
                )
    await client.aclose()
    assert sent[0] == sent[1] != sent[2] == sent[3]


async def test_a_checkpoint_that_its_history_does_not_show_goes_no_further(monkeypatch: pytest.MonkeyPatch) -> None:
    worker, client = scope_worker(ScopeAfterASideEffect)
    histories(worker, monkeypatch, [started()], [started()])
    client.checkpoint_cancellation_scope_prefix_on_claim.return_value = {}
    await worker._run_workflow_task(task([started()]))
    client.open_cancellation_scope_on_claim.assert_not_called()
    client.complete_workflow_task.assert_not_called()
    assert client.fail_workflow_task.await_args.kwargs["failure_reason"] == "workflow_task_aborted"


def assert_retried(client: AsyncMock) -> None:
    client.complete_workflow_task.assert_not_called()
    report = client.fail_workflow_task.call_args.kwargs
    # The Server blocks a run whose failure looks like a replay failure.
    assert report["failure_reason"] == "workflow_task_request_failed"
    assert report["failure_type"] == "WorkflowTaskRequestFailed"
    assert "replay" not in report["message"]


@pytest.mark.parametrize("lost", LOST, ids=lambda error: type(error).__name__)
@pytest.mark.parametrize("request_name", ["checkpoint", "open"])
async def test_an_unanswered_request_before_the_scope_retries_the_task(
    request_name: str, lost: Exception,
) -> None:
    worker, client = scope_worker(ScopeAfterASideEffect)
    client.checkpoint_cancellation_scope_prefix_on_claim.side_effect = lost
    client.open_cancellation_scope_on_claim.side_effect = lost
    await worker._run_workflow_task(task([started()] if request_name == "checkpoint" else [started(), side_effect()]))
    assert client.open_cancellation_scope_on_claim.called is (request_name == "open")
    assert_retried(client)


@pytest.mark.parametrize("refusal", [
    ServerError(409, {"opened": False, "reason": "cancellation_scope_run_not_active"}),
    InvalidArgument("The request is invalid."),
], ids=["conflict", "invalid"])
@pytest.mark.parametrize("request_name", ["checkpoint", "open"])
async def test_a_refused_request_before_the_scope_retries_the_task(request_name: str, refusal: Exception) -> None:
    worker, client = scope_worker(ScopeAfterASideEffect)
    client.checkpoint_cancellation_scope_prefix_on_claim.side_effect = refusal
    client.open_cancellation_scope_on_claim.side_effect = refusal
    await worker._run_workflow_task(task([started()] if request_name == "checkpoint" else [started(), side_effect()]))
    assert client.open_cancellation_scope_on_claim.called is (request_name == "open")
    assert_retried(client)


@pytest.mark.parametrize("lost", LOST, ids=lambda e: type(e).__name__)
@pytest.mark.parametrize("phase", ["prepare", "deliver"])
async def test_an_unanswered_delivery_retries_the_task(phase: str, lost: Exception) -> None:
    value = recorded("open")
    history = value["history"]
    prepared = next(index for index, item in enumerate(history)
                    if item["event_type"] == "CancellationScopeDeliveryPrepared")
    worker, client = scope_worker(CancelledGroupWorkflow)
    client.namespace = "default"
    answers: list[Any] = [lost]
    if phase == "deliver":
        after = history[:prepared + 1]
        intent = replay(value, after).cancellation_scope_delivery
        assert intent is not None and intent.preparation is not None
        answers.insert(0, CancellationScopeDeliveryReceipt(intent.preparation, None, tuple(after)))
    client.cancellation_scope_boundary_on_claim.side_effect = answers
    run = value["workflow"]
    await worker._run_workflow_task({
        **task(history[:prepared]), "workflow_type": run["type"], "workflow_id": run["workflow_id"],
        "run_id": run["run_id"], "arguments": serializer.encode(run["input"], codec="avro"),
    })
    phases = [call.kwargs["phase"] for call in client.cancellation_scope_boundary_on_claim.await_args_list]
    assert phases == (["prepare"] if phase == "prepare" else ["prepare", "deliver"])
    assert_retried(client)


async def test_a_task_ends_while_an_activity_of_its_cancelled_scope_stops() -> None:
    value = recorded("open")
    history = value["history"]
    prepared = next(index for index, item in enumerate(history)
                    if item["event_type"] == "CancellationScopeDeliveryPrepared")
    worker, client = scope_worker(CancelledGroupWorkflow)
    client.namespace = "default"
    after = history[:prepared + 1]
    intent = replay(value, after).cancellation_scope_delivery
    assert intent is not None and intent.preparation is not None
    client.cancellation_scope_boundary_on_claim.return_value = CancellationScopeDeliveryReceipt(
        intent.preparation, None, tuple(after))
    run = value["workflow"]
    await worker._run_workflow_task({
        **task(history[:prepared]), "workflow_type": run["type"], "workflow_id": run["workflow_id"],
        "run_id": run["run_id"], "arguments": serializer.encode(run["input"], codec="avro"),
    })
    phases = [call.kwargs["phase"] for call in client.cancellation_scope_boundary_on_claim.await_args_list]
    assert phases == ["prepare", "deliver"]
    client.fail_workflow_task.assert_not_awaited()
    assert client.complete_workflow_task.await_args.kwargs["commands"] == []


@pytest.mark.parametrize("request_name", ["checkpoint", "open"])
async def test_a_request_before_the_scope_is_repeated_while_the_lease_lasts(
    request_name: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker, client = scope_worker(ScopeAfterASideEffect)
    sleeps = AsyncMock()
    worker._retry_sleep = sleeps
    away = [ServerError(503, {"reason": "invented"})] * 4 + [TimeoutError()]
    refusal = ServerError(409, {"reason": "cancellation_scope_run_not_active"})
    client.checkpoint_cancellation_scope_prefix_on_claim.side_effect = (
        [*away, {"history_refresh_page_token": "MA=="}] if request_name == "checkpoint" else None)
    client.open_cancellation_scope_on_claim.side_effect = [*away, refusal] if request_name == "open" else refusal
    history = [started()] if request_name == "checkpoint" else [started(), side_effect()]
    histories(worker, monkeypatch, history, [started(), side_effect()])
    await worker._run_workflow_task({**task(history), "_lease_until": time.monotonic() + 300})
    assert sleeps.await_count == 5
    checkpoints = client.checkpoint_cancellation_scope_prefix_on_claim.await_count
    openings = client.open_cancellation_scope_on_claim.await_count
    assert (checkpoints, openings) == ((6, 1) if request_name == "checkpoint" else (0, 6))
    times = [call.kwargs["timeout_seconds"] for call in client.open_cancellation_scope_on_claim.await_args_list]
    assert times == [5, 10, 20, 40, 40, 40][:openings]


async def test_each_repeat_of_a_delivery_has_more_time() -> None:
    """Otherwise a Server whose answers take longer than the first limit could never deliver the cancellation."""
    value = recorded("open")
    history = value["history"]
    prepared = next(index for index, item in enumerate(history)
                    if item["event_type"] == "CancellationScopeDeliveryPrepared")
    worker, client = scope_worker(CancelledGroupWorkflow)
    client.namespace = "default"
    worker._retry_sleep = AsyncMock()
    after = history[:prepared + 1]
    intent = replay(value, after).cancellation_scope_delivery
    assert intent is not None and intent.preparation is not None
    receipt = CancellationScopeDeliveryReceipt(intent.preparation, None, tuple(after))
    times: list[float] = []

    async def deliver(*, budget: CancellationScopeBudget, **_: Any) -> CancellationScopeDeliveryReceipt:
        times.append(round(budget.remaining()))
        if times[-1] < 20:
            raise TimeoutError
        return receipt

    client.cancellation_scope_boundary_on_claim.side_effect = deliver
    run = value["workflow"]
    await worker._run_workflow_task({
        **task(history[:prepared]), "workflow_type": run["type"], "workflow_id": run["workflow_id"],
        "run_id": run["run_id"], "arguments": serializer.encode(run["input"], codec="avro"),
        "_lease_until": time.monotonic() + 300,
    })
    assert times == [5, 10, 20, 5, 10, 20]
    client.fail_workflow_task.assert_not_awaited()


def respond(change: dict[str, Any]) -> Callable[..., Awaitable[dict[str, Any]]]:
    async def _request(method: str, path: str, **options: Any) -> dict[str, Any]:
        body = options["json"]
        assert (method, path) == ("POST", "/worker/workflow-tasks/task-one/cancellation-scopes/checkpoint")
        return {
            "checkpointed": True, "reason": None, "task_id": "task-one", "workflow_run_id": "run-one",
            "lease_owner": body["lease_owner"], "workflow_task_attempt": body["workflow_task_attempt"],
            "checkpoint_id": body["checkpoint_id"], "start_sequence": body["start_sequence"],
            "next_sequence": 6, **change,
        }
    return _request


@pytest.mark.parametrize("change", [{}, {"next_sequence": 9}, {"task_id": "other"}, {"checkpointed": False}])
async def test_a_checkpoint_receipt_must_match_its_request(
    change: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = Client("http://server")
    monkeypatch.setattr(client, "_request", respond(change))
    call = client.checkpoint_cancellation_scope_prefix_on_claim(
        task_id="task-one", run_id="run-one", lease_owner="worker", workflow_task_attempt=1, start_sequence=4,
        # The cancellation of a race's loser takes no sequence.
        commands=[{"type": "record_side_effect"}, {"type": "cancel_selection_operation"}, {"type": "upsert_memo"}],
    )
    if change:
        with pytest.raises(ServerError):
            await call
    else:
        assert (await call)["next_sequence"] == 6


@pytest.mark.parametrize("change", [{"run_id": ""}, {"workflow_task_attempt": 0}, {"start_sequence": True}])
async def test_a_checkpoint_needs_its_original_identity(change: dict[str, Any]) -> None:
    arguments: dict[str, Any] = {
        "task_id": "task-one", "run_id": "run-one", "lease_owner": "worker", "workflow_task_attempt": 1,
        "start_sequence": 4, "commands": [], **change,
    }
    with pytest.raises(ValueError):
        await Client("http://server").checkpoint_cancellation_scope_prefix_on_claim(**arguments)
